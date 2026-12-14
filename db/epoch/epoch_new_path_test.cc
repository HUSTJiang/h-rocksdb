#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <limits>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <vector>
#include <unistd.h>
#ifndef NDEBUG
#include <spawn.h>
#include <sys/wait.h>
#include "file/writable_file_writer.h"
#endif

#include "rocksdb/db.h"
#include "rocksdb/epoch_ordered_boundaries.h"
#include "rocksdb/epoch_route_router.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/file_system.h"
#include "rocksdb/statistics.h"
#include "rocksdb/utilities/stackable_db.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/options.h"
#include "rocksdb/route_read_table.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/versioned_hash_memtable.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "db/memtable.h"
#include "db/read_callback.h"
#include "db/table_cache.h"
#include "memory/arena.h"
#include "table/epoch_slab/read_capsule.h"
#include "table/multiget_context.h"
#include "test_util/testharness.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {

// Failure-injection tests use the SyncPoint runtime, which only exists in
// Debug builds (NDEBUG compiles it away); their Release bodies are empty.
Options EpochOptions(bool data_cache = false) {
  Options o;
  o.create_if_missing = true;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 32 << 10;
  o.max_write_buffer_number = 3;
  o.level0_file_num_compaction_trigger = 1 << 20;
  o.level0_slowdown_writes_trigger = 1 << 20;
  o.level0_stop_writes_trigger = 1 << 20;
  o.epoch_slab_options.enable_epoch_system = true;

  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 1;
  o.epoch_slab_options.max_pending_groups = 128;

  o.epoch_slab_options.target_file_size = 32 << 10;
  RouteReadTableOptions table;
  table.hash_keys = {{13, 29, 47, 71}};
  table.block_size = 4096;
  if (data_cache) table.block_cache = NewLRUCache(4U << 20);
  o.table_factory.reset(NewRouteReadTableFactory(table));
  return o;
}

std::string TestPath(const char* name) {
  return test::TmpDir() + "/epoch_new_path_" + name + "_" +
         std::to_string(static_cast<unsigned long long>(getpid()));
}

// mix-final: the epoch path is scoped to the column family named "index", so
// every epoch test opens that CF next to the default one and routes the
// no-handle DB operations to it. This wrapper keeps the test bodies unchanged
// while the epoch engine works on the "index" CF only.
std::set<DB*>& EpochWrappedDbs() {
  static std::set<DB*> dbs;
  return dbs;
}

class EpochTestDB : public StackableDB {
 public:
  EpochTestDB(DB* db, std::vector<ColumnFamilyHandle*> handles,
              ColumnFamilyHandle* index)
      : StackableDB(db), handles_(std::move(handles)), index_(index) {
    EpochWrappedDbs().insert(this);
  }
  ~EpochTestDB() override {
    EpochWrappedDbs().erase(this);
    for (auto* handle : handles_) {
      delete handle;
    }
  }

  using StackableDB::Delete;
  using StackableDB::Flush;
  using StackableDB::Get;
  using StackableDB::Merge;
  using StackableDB::MultiGet;
  using StackableDB::NewIterator;
  using StackableDB::Put;
  using StackableDB::SingleDelete;
  using StackableDB::Write;

  ColumnFamilyHandle* DefaultColumnFamily() const override { return index_; }

  Status Put(const WriteOptions& options, const Slice& key,
             const Slice& value) override {
    return db_->Put(options, index_, key, value);
  }
  Status Delete(const WriteOptions& options, const Slice& key) override {
    return db_->Delete(options, index_, key);
  }
  Status SingleDelete(const WriteOptions& options, const Slice& key) override {
    return db_->SingleDelete(options, index_, key);
  }
  Status Merge(const WriteOptions& options, const Slice& key,
               const Slice& value) override {
    return db_->Merge(options, index_, key, value);
  }
  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override {
    return db_->Get(options, index_, key, value);
  }
  std::vector<Status> MultiGet(const ReadOptions& options,
                               const std::vector<Slice>& keys,
                               std::vector<std::string>* values) override {
    return db_->MultiGet(options,
                         std::vector<ColumnFamilyHandle*>(keys.size(), index_),
                         keys, values);
  }
  Status Flush(const FlushOptions& options) override {
    return db_->Flush(options, index_);
  }
  Iterator* NewIterator(const ReadOptions& options) override {
    return db_->NewIterator(options, index_);
  }
  Status Write(const WriteOptions& options, WriteBatch* updates) override {
    return db_->Write(options, updates);
  }

 private:
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* index_;
};

// Engine-internal tests use generic keys and cross-table range tombstones.
// They run with an explicit custom router that reproduces the legacy
// full-user-key route rule and does not claim the GaussDB no-cross-route
// contract, so the O1 check stays inert for them; the GaussDB-router tests
// open their own DBs with the default (built-in) router.
class FullKeyRouteRouter final : public EpochRouteRouter {
 public:
  const char* Name() const override { return "test.FullKeyRouteRouter.v1"; }
  void EncodeConfig(std::string* out) const override { out->clear(); }
  void RouteKey(const Slice& user_key, std::string* out) const override {
    out->assign(user_key.data(), user_key.size());
  }
};

// Test-only route-assignment-overriding router (the former built-in
// table-hash mode): every key of one table shares a route, tables spread
// across the routes, and the identity is distinct from the built-in router.
class TableHashRouteRouter final : public EpochRouteRouter {
 public:
  const char* Name() const override { return "test.TableHashRouteRouter.v1"; }
  void EncodeConfig(std::string* out) const override { out->assign(1, 'H'); }
  void RouteKey(const Slice& user_key, std::string* out) const override {
    const size_t n = user_key.size() < 8 ? user_key.size() : 8;
    out->assign(8, '\0');
    if (n != 0) {
      memcpy(&(*out)[0], user_key.data(), n);
    }
  }
  uint64_t AssignRoute(const Slice& user_key,
                       uint64_t route_count) const override {
    std::string route_key;
    RouteKey(user_key, &route_key);
    uint64_t h = 0xcbf29ce484222325ull;  // FNV-1a 64
    for (unsigned char c : route_key) {
      h ^= c;
      h *= 0x100000001b3ull;
    }
    return route_count == 0 ? 0 : h % route_count;
  }
  bool overrides_route_assignment() const override { return true; }
  bool range_ops_are_single_route() const override { return true; }
};

// Transaction-style visibility filter used by the callback fast-path tests:
// hides one sequence range (like an unprepared or rolled-back GaussDB
// transaction record) while every other version stays visible. This mirrors
// GaussdbTxnReadCallback::IsVisibleFullCheck without pulling in the transaction
// stack.
class HidingReadCallback : public ReadCallback {
 public:
  HidingReadCallback(SequenceNumber hidden_begin, SequenceNumber hidden_end)
      : ReadCallback(kMaxSequenceNumber),
        hidden_begin_(hidden_begin),
        hidden_end_(hidden_end) {}
  bool IsVisibleFullCheck(SequenceNumber seq) override {
    return seq < hidden_begin_ || seq > hidden_end_;
  }

 private:
  SequenceNumber hidden_begin_;
  SequenceNumber hidden_end_;
};

// Immediate bytewise successor with carry: the upper bound DWS produces for a
// packed whole-relation range (KVPack / IndexMetaBinpacker::PackRange).
std::string ImmediateSuccessor(const std::string& key) {
  std::string out = key;
  for (size_t i = out.size(); i > 0; --i) {
    unsigned char* byte = reinterpret_cast<unsigned char*>(&out[i - 1]);
    if (*byte != 0xFF) {
      ++(*byte);
      out.resize(i);
      return out;
    }
  }
  return std::string();
}

ColumnFamilyOptions ReadIndexCfOptions(const Options& options) {
  ColumnFamilyOptions result(options);
  if (!result.table_factory->GetOptions<RouteReadTableOptions>()) {
    RouteReadTableOptions table;
    table.hash_keys = {{13, 29, 47, 71}};
    if (const auto* native = result.table_factory->GetOptions<BlockBasedTableOptions>())
      table.block_size = std::max<size_t>(1024, native->block_size);
    result.table_factory.reset(NewRouteReadTableFactory(table));
  }
  return result;
}

std::vector<ColumnFamilyDescriptor> EpochCfDescs(const Options& options) {
  ColumnFamilyOptions ordinary(options);
  ordinary.table_factory.reset(NewBlockBasedTableFactory());
  return {ColumnFamilyDescriptor(kDefaultColumnFamilyName, ordinary),
          ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
}

// Opens `path` with {default, index} and wraps the result so the no-handle DB
// operations target the epoch-managed "index" CF.
Status OpenEpochDB(const Options& in_options, const std::string& path,
                   DB** raw) {
  Options options = in_options;
  if (options.epoch_slab_options.route_router == nullptr) {
    options.epoch_slab_options.route_router =
        std::make_shared<const FullKeyRouteRouter>();
  }
  options.create_missing_column_families = true;
  std::vector<ColumnFamilyDescriptor> cf_descs = EpochCfDescs(options);
  std::vector<ColumnFamilyHandle*> handles;
  Status s = DB::Open(options, path, cf_descs, &handles, raw);
  if (!s.ok()) {
    for (auto* handle : handles) {
      delete handle;
    }
    return s;
  }
  ColumnFamilyHandle* index = handles[1];
  *raw = new EpochTestDB(*raw, std::move(handles), index);
  return s;
}

// Unwraps the test wrapper (if any) to reach DBImpl internals.
DBImpl* EpochImpl(DB* db) {
  if (EpochWrappedDbs().count(db) > 0) {
    return static_cast<DBImpl*>(static_cast<StackableDB*>(db)->GetBaseDB());
  }
  return static_cast<DBImpl*>(db);
}

void OpenFresh(const std::string& path, std::unique_ptr<DB>* db) {
  Options options = EpochOptions();
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db->reset(raw);
}

// Inject at the filesystem interface used by MANIFEST writes and WAL creation.
class ManifestFaultFS : public FileSystemWrapper {
 public:
  enum class Fault {
    kNone, kAppend, kSync, kSyncedButError,
    kCurrentRename, kCurrentRenamedButError, kCreateWal
  };
  ManifestFaultFS() : FileSystemWrapper(FileSystem::Default()) {}
  const char* Name() const override { return "ManifestFaultFS"; }
  void Arm(Fault fault, std::function<void()> observer) {
    observer_ = std::move(observer);
    fault_.store(fault);
  }
  unsigned failures() const { return failures_.load(); }
  uint64_t attempted_bytes() const { return attempted_bytes_.load(); }
  uint64_t completed_bytes() const { return completed_bytes_.load(); }
  IOStatus RenameFile(const std::string& from, const std::string& to,
                      const IOOptions& options, IODebugContext* dbg) override {
    const auto slash = to.find_last_of('/');
    const bool current = to.substr(slash == std::string::npos ? 0 : slash + 1) == "CURRENT";
    if (current && Consume(Fault::kCurrentRename))
      return IOStatus::IOError("CURRENT rename filesystem fault");
    IOStatus status = target()->RenameFile(from, to, options, dbg);
    if (current && status.ok() && Consume(Fault::kCurrentRenamedButError))
      return IOStatus::IOError("CURRENT renamed but filesystem returned error");
    return status;
  }
  IOStatus NewWritableFile(const std::string& path, const FileOptions& options,
                          std::unique_ptr<FSWritableFile>* result,
                          IODebugContext* dbg) override {
    if (path.size() > 4 && path.compare(path.size() - 4, 4, ".log") == 0 &&
        Consume(Fault::kCreateWal)) {
      return IOStatus::IOError("WAL creation filesystem fault");
    }
    IOStatus status = target()->NewWritableFile(path, options, result, dbg);
    const auto slash = path.find_last_of('/');
    if (status.ok() && path.compare(slash == std::string::npos ? 0 : slash + 1,
                                   9, "MANIFEST-") == 0)
      result->reset(new File(std::move(*result), this));
    return status;
  }

 private:
  class File : public FSWritableFileOwnerWrapper {
   public:
    File(std::unique_ptr<FSWritableFile>&& file, ManifestFaultFS* fs)
        : FSWritableFileOwnerWrapper(std::move(file)), fs_(fs) {}
    IOStatus Append(const Slice& data, const IOOptions& options,
                    IODebugContext* dbg) override {
      fs_->attempted_bytes_.fetch_add(data.size());
      if (fs_->Consume(Fault::kAppend)) return Error();
      IOStatus status = target()->Append(data, options, dbg);
      if (status.ok()) fs_->completed_bytes_.fetch_add(data.size());
      return status;
    }
    IOStatus Append(const Slice& data, const IOOptions& options,
                    const DataVerificationInfo&, IODebugContext* dbg) override {
      return Append(data, options, dbg);
    }
    IOStatus Sync(const IOOptions& options, IODebugContext* dbg) override {
      return SyncImpl(options, dbg, false);
    }
    IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
      return SyncImpl(options, dbg, true);
    }

   private:
    static IOStatus Error() { return IOStatus::IOError("MANIFEST filesystem fault"); }
    IOStatus SyncImpl(const IOOptions& options, IODebugContext* dbg, bool full) {
      if (fs_->Consume(Fault::kSync)) return Error();
      IOStatus status = full ? target()->Fsync(options, dbg)
                            : target()->Sync(options, dbg);
      if (status.ok() && fs_->Consume(Fault::kSyncedButError)) return Error();
      return status;
    }
    ManifestFaultFS* fs_;
  };
  bool Consume(Fault expected) {
    if (!fault_.compare_exchange_strong(expected, Fault::kNone)) return false;
    if (observer_) observer_();
    ++failures_;
    return true;
  }
  std::atomic<Fault> fault_{Fault::kNone};
  std::function<void()> observer_;
  std::atomic<unsigned> failures_{0};
  std::atomic<uint64_t> attempted_bytes_{0}, completed_bytes_{0};
};

TEST(EpochNewPathTest, CustomManifestIoFailureKeepsSourcesAndCompactionRetry) {
  for (auto fault : {ManifestFaultFS::Fault::kAppend, ManifestFaultFS::Fault::kSync,
                     ManifestFaultFS::Fault::kSyncedButError}) {
    SCOPED_TRACE(static_cast<int>(fault));
    auto fs = std::make_shared<ManifestFaultFS>();
    auto env = NewCompositeEnv(fs);
    Options options = EpochOptions();
    options.env = env.get();
    options.write_buffer_size = 1 << 20;
    RouteReadTableOptions table;
    table.hash_keys = {{349, 353, 359, 367}};
    table.source_class_bits = 0;
    options.table_factory.reset(NewRouteReadTableFactory(table));
    const auto path = TestPath("custom_manifest_io_retry") +
                      std::to_string(static_cast<int>(fault));
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    engine->StopCompactionThread();
    WriteOptions write;
    write.sync = true;
    for (unsigned i = 0; i < 5; ++i) {
      ASSERT_OK(db->Put(write, "same-route", "value-" + std::to_string(i)));
      ASSERT_OK(db->Put(write, "kept", "kept-value"));
      if (i == 0) {
        ASSERT_OK(db->Put(write, "old-only", "old-only-value"));
      }
      ASSERT_OK(db->Flush(FlushOptions()));
    }
    const auto pinned = engine->current_snapshot();
    const auto image = pinned->route_state(0)->read_source;
    const auto files = image->CanonicalFiles();
    const Snapshot* history = db->GetSnapshot();
    bool unchanged_during_io = false;
    fs->Arm(fault, [&] {
      unchanged_during_io = engine->current_snapshot()->route_state(0)->read_source == image;
    });
    EXPECT_FALSE(engine->RunOneCompaction());
    ASSERT_EQ(1U, fs->failures());
    ASSERT_TRUE(unchanged_during_io);
    EXPECT_GT(EpochImpl(db.get())->GetVersionSet()->UncertainManifestSstCount(), 0U);
    EXPECT_EQ(image, engine->current_snapshot()->route_state(0)->read_source);
    EXPECT_EQ(files, image->CanonicalFiles());
    std::string value;
    ReadOptions old;
    old.snapshot = history;
    ASSERT_OK(db->Get(old, "same-route", &value));
    EXPECT_EQ("value-4", value);
    ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
    EXPECT_EQ("value-4", value);
    EXPECT_TRUE(engine->RunOneCompaction());
    EXPECT_EQ(0U, EpochImpl(db.get())->GetVersionSet()->UncertainManifestSstCount());
    EXPECT_EQ(files, image->CanonicalFiles());
    db->ReleaseSnapshot(history);
    fprintf(stderr, "manifest_io_retry fault=%u attempted=%llu completed=%llu\n",
            static_cast<unsigned>(fault),
            static_cast<unsigned long long>(fs->attempted_bytes()),
            static_cast<unsigned long long>(fs->completed_bytes()));
    db.reset();
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
    EXPECT_EQ("value-4", value);
    ASSERT_OK(db->Get(ReadOptions(), "kept", &value));
    EXPECT_EQ("kept-value", value);
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST(EpochNewPathTest, CustomManifestIoUncertainCommitRecoversBeforeRetry) {
  auto fs = std::make_shared<ManifestFaultFS>();
  auto env = NewCompositeEnv(fs);
  Options options = EpochOptions();
  options.env = env.get();
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  table.hash_keys = {{373, 379, 383, 389}};
  table.source_class_bits = 0;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_manifest_io_uncertain_reopen");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  WriteOptions write;
  write.sync = true;
  for (unsigned i = 0; i < 5; ++i) {
    ASSERT_OK(db->Put(write, "same-route", "value-" + std::to_string(i)));
    ASSERT_OK(db->Put(write, "kept", "kept-value"));
    if (i == 0) {
        ASSERT_OK(db->Put(write, "old-only", "old-only-value"));
      }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  const auto pinned = engine->current_snapshot();
  const auto image = pinned->route_state(0)->read_source;
  fs->Arm(ManifestFaultFS::Fault::kSyncedButError, [] {});
  ASSERT_FALSE(engine->RunOneCompaction());
  ASSERT_EQ(1U, fs->failures());
  ASSERT_EQ(image, engine->current_snapshot()->route_state(0)->read_source);
  // The device may have persisted bytes despite an error. Do not rely on a
  // successful second commit to replace CURRENT and hide an unsafe first one.
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
  EXPECT_EQ("value-4", value);
  ASSERT_OK(db->Get(ReadOptions(), "kept", &value));
  EXPECT_EQ("kept-value", value);
  ASSERT_OK(db->Get(ReadOptions(), "old-only", &value));
  EXPECT_EQ("old-only-value", value);
  ASSERT_TRUE(db->Get(ReadOptions(), "missing", &value).IsNotFound());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST(EpochNewPathTest, CustomManifestFlushIoFailureRecoversSyncedWritesAndDeletes) {
  for (auto fault : {ManifestFaultFS::Fault::kAppend,
                     ManifestFaultFS::Fault::kSyncedButError}) {
    SCOPED_TRACE(static_cast<int>(fault));
    auto fs = std::make_shared<ManifestFaultFS>();
    auto env = NewCompositeEnv(fs);
    Options options = EpochOptions();
    options.env = env.get();
    options.write_buffer_size = 1 << 20;
    options.avoid_flush_during_shutdown = true;
    RouteReadTableOptions table;
    table.hash_keys = {{397, 401, 409, 419}};
    table.source_class_bits = 0;
    options.table_factory.reset(NewRouteReadTableFactory(table));
    const auto path = TestPath("custom_manifest_flush_io") +
                      std::to_string(static_cast<int>(fault));
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    engine->StopCompactionThread();
    WriteOptions write;
    write.sync = true;
    for (const auto& key : {"updated", "victim", "range-key", "kept"})
      ASSERT_OK(db->Put(write, key, "before"));
    ASSERT_OK(db->Flush(FlushOptions()));
    const auto pinned = engine->current_snapshot();
    const auto image = pinned->route_state(0)->read_source;
    const auto files = image->CanonicalFiles();
    const Snapshot* snapshot = db->GetSnapshot();
    ASSERT_OK(db->Put(write, "updated", "after"));
    ASSERT_OK(db->Delete(write, "victim"));
    ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), "range", "range~"));
    bool unchanged_during_io = false;
    fs->Arm(fault, [&] {
      unchanged_during_io = engine->current_snapshot()->route_state(0)->read_source == image;
    });
    const Status flushed = db->Flush(FlushOptions());
    ASSERT_TRUE(flushed.IsIOError()) << flushed.ToString();
    ASSERT_EQ(1U, fs->failures());
    ASSERT_TRUE(unchanged_during_io);
    ASSERT_EQ(image, engine->current_snapshot()->route_state(0)->read_source);
    ASSERT_EQ(files, image->CanonicalFiles());
    std::string value;
    ReadOptions history;
    history.snapshot = snapshot;
    ASSERT_OK(db->Get(history, "updated", &value));
    EXPECT_EQ("before", value);
    ASSERT_OK(db->Get(ReadOptions(), "updated", &value));
    EXPECT_EQ("after", value);
    EXPECT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
    EXPECT_TRUE(db->Get(ReadOptions(), "range-key", &value).IsNotFound());
    db->ReleaseSnapshot(snapshot);
    db.reset();
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    ASSERT_OK(db->Get(ReadOptions(), "updated", &value));
    EXPECT_EQ("after", value);
    ASSERT_OK(db->Get(ReadOptions(), "kept", &value));
    EXPECT_EQ("before", value);
    EXPECT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
    EXPECT_TRUE(db->Get(ReadOptions(), "range-key", &value).IsNotFound());
    EXPECT_TRUE(db->Get(ReadOptions(), "missing", &value).IsNotFound());
    TablePropertiesCollection properties;
    ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
    for (const auto& file : properties) {
      EXPECT_EQ(0U, file.second->filter_size);
      EXPECT_EQ(0U, file.second->index_size);
      EXPECT_EQ(0U, file.second->user_collected_properties.count("epoch.route_side.v1"));
    }
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST(EpochNewPathTest, CustomCurrentRenameIoUncertaintyRecoversBeforeRetry) {
  for (auto fault : {ManifestFaultFS::Fault::kCurrentRename,
                     ManifestFaultFS::Fault::kCurrentRenamedButError}) {
    SCOPED_TRACE(static_cast<int>(fault));
    auto fs = std::make_shared<ManifestFaultFS>();
    auto env = NewCompositeEnv(fs);
    Options options = EpochOptions();
    options.env = env.get();
    options.write_buffer_size = 1 << 20;
    options.max_manifest_file_size = 1;  // force the actual CURRENT switch
    RouteReadTableOptions table;
    table.hash_keys = {{421, 431, 433, 439}};
    table.source_class_bits = 0;
    options.table_factory.reset(NewRouteReadTableFactory(table));
    const auto path = TestPath("custom_current_rename_io") +
                      std::to_string(static_cast<int>(fault));
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    engine->StopCompactionThread();
    WriteOptions write;
    write.sync = true;
    for (unsigned i = 0; i < 5; ++i) {
      ASSERT_OK(db->Put(write, "same-route", "value-" + std::to_string(i)));
      if (i == 0) { ASSERT_OK(db->Put(write, "old-only", "old-only-value")); }
      ASSERT_OK(db->Flush(FlushOptions()));
    }
    const auto pinned = engine->current_snapshot();
    const auto image = pinned->route_state(0)->read_source;
    bool unchanged_during_io = false;
    fs->Arm(fault, [&] {
      unchanged_during_io = engine->current_snapshot()->route_state(0)->read_source == image;
    });
    ASSERT_FALSE(engine->RunOneCompaction());
    ASSERT_EQ(1U, fs->failures());
    ASSERT_TRUE(unchanged_during_io);
    ASSERT_EQ(image, engine->current_snapshot()->route_state(0)->read_source);
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
    EXPECT_EQ("value-4", value);
    // Snapshot backup must describe the acknowledged in-memory Version even
    // if CURRENT on disk may already name the unacknowledged candidate.
    const std::string backup_path = path + "-backup";
    const std::string restore_path = path + "-restored";
    ASSERT_OK(DestroyDB(restore_path, options));
    BackupEngineOptions backup_options(backup_path);
    backup_options.destroy_old_data = true;
    BackupEngine* raw_backup = nullptr;
    ASSERT_OK(BackupEngine::Open(env.get(), backup_options, &raw_backup));
    std::unique_ptr<BackupEngine> backup(raw_backup);
    ASSERT_OK(backup->CreateNewBackup(db.get(), false));
    ASSERT_OK(backup->VerifyBackup(1, true));
    ASSERT_OK(backup->RestoreDBFromLatestBackup(restore_path, restore_path));
    DB* restored_raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, restore_path, &restored_raw));
    std::unique_ptr<DB> restored(restored_raw);
    ASSERT_OK(restored->Get(ReadOptions(), "same-route", &value));
    EXPECT_EQ("value-4", value);
    ASSERT_OK(restored->Get(ReadOptions(), "old-only", &value));
    EXPECT_EQ("old-only-value", value);
    restored.reset();
    backup.reset();
    ASSERT_OK(DestroyDB(restore_path, options));
    db.reset();
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
    EXPECT_EQ("value-4", value);
    ASSERT_OK(db->Get(ReadOptions(), "old-only", &value));
    EXPECT_EQ("old-only-value", value);
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
  }
}

class EpochDataCacheTest : public ::testing::TestWithParam<bool> {};
INSTANTIATE_TEST_CASE_P(CacheOffAndDataOnly, EpochDataCacheTest,
                        ::testing::Values(false, true));

TEST_P(EpochDataCacheTest, CustomReaderRouteFallbackRangesHistoryAndReopen) {
  Options options = EpochOptions(GetParam());
  options.epoch_slab_options.non_bottom_stages = 2;
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  if (GetParam()) table.block_cache = NewLRUCache(4U << 20);
  table.hash_keys = {{37, 41, 43, 47}};
  table.counters = std::make_shared<RouteReadTableCounters>();
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_reader_fallback");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(nullptr, engine);
  engine->StopCompactionThread();
  {
    // Publication checks the worker evidence against this CF's output facts,
    // not merely against the capsule's own self-consistent header.
    epoch::ReadCapsuleBinding binding;
    binding.cf_id = db->DefaultColumnFamily()->GetID();
    binding.file_number = binding.fifo_lineage = 900;
    binding.format_generation = 2;
    binding.hash_protocol_generation = table.hash_generation;
    binding.projection_scopes = binding.coverage_count = 4;
    epoch::ReadCapsuleBuilder capsule(4);
    ASSERT_OK(capsule.Add(0, 0));
    std::string bytes;
    ASSERT_OK(capsule.Finish(binding, &bytes));
    epoch::MetadataPatch patch;
    patch.output_capsules = std::make_shared<epoch::ReadCapsuleOutputs>();
    ASSERT_OK(patch.output_capsules->Record(binding, bytes));
    epoch::FileFact fact;
    fact.file_number = 900;
    patch.files_add.push_back(fact);
    ASSERT_OK(engine->TEST_ValidateReadOutputCapsules(patch));
    patch.files_add[0].file_number = 901;
    EXPECT_TRUE(engine->TEST_ValidateReadOutputCapsules(patch).IsCorruption());
    patch.files_add[0] = fact;
    patch.files_add[0].partition = 1;
    EXPECT_TRUE(engine->TEST_ValidateReadOutputCapsules(patch).IsCorruption());
    patch.files_add.clear();
    EXPECT_TRUE(engine->TEST_ValidateReadOutputCapsules(patch).IsCorruption());
    patch.files_add.push_back(fact);
    ++binding.hash_protocol_generation;
    epoch::ReadCapsuleBuilder other(4);
    ASSERT_OK(other.Finish(binding, &bytes));
    patch.output_capsules = std::make_shared<epoch::ReadCapsuleOutputs>();
    ASSERT_OK(patch.output_capsules->Record(binding, bytes));
    EXPECT_TRUE(engine->TEST_ValidateReadOutputCapsules(patch).IsCorruption());
  }
  const WriteOptions write;
  ASSERT_OK(db->Put(write, "a", "old-a"));
  ASSERT_OK(db->Put(write, "b", "old-b"));
  ASSERT_OK(db->Put(write, "d", "old-d"));
  ASSERT_OK(db->Put(write, "x", "old-x"));
  ASSERT_OK(db->Put(write, "z", "old-z"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* before = db->GetSnapshot();
  ASSERT_OK(db->Put(write, "a", "new-a"));
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), "a", "c"));
  ASSERT_OK(db->Delete(write, "d"));
  ASSERT_OK(db->Put(write, "z", "new-z"));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto check = [&] {
    std::string value;
    EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
    EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
    EXPECT_TRUE(db->Get(ReadOptions(), "d", &value).IsNotFound());
    const auto count = table.counters->data_block_requests.load();
    EXPECT_OK(db->Get(ReadOptions(), "z", &value));
    EXPECT_EQ("new-z", value);
    EXPECT_EQ(count + 1, table.counters->data_block_requests.load());
    const auto old_count = table.counters->data_block_requests.load();
    EXPECT_OK(db->Get(ReadOptions(), "x", &value));
    EXPECT_EQ("old-x", value);
    EXPECT_EQ(old_count + 1, table.counters->data_block_requests.load());
    std::vector<std::string> values;
    const auto statuses =
        db->MultiGet(ReadOptions(), {Slice("a"), Slice("z")}, &values);
    ASSERT_EQ(2U, statuses.size());
    EXPECT_TRUE(statuses[0].IsNotFound());
    EXPECT_OK(statuses[1]);
    EXPECT_EQ("new-z", values[1]);
    epoch::ReadHashProtocol hash;
    hash.cf_id = db->DefaultColumnFamily()->GetID();
    hash.normalization_id = table.normalization_id;
    hash.SetKeys(table.hash_keys);
    const uint64_t route = engine->partition_map().AssignStableRoute("z");
    const auto* state = engine->TEST_RouteState(route);
    ASSERT_NE(nullptr, state);
    ASSERT_NE(nullptr, state->read_source);
    const auto probe = state->read_source->LookupIdentity(hash.Hash("z").identity());
    EXPECT_TRUE(probe.branch == epoch::ReadSourceProjection::Branch::kProven ||
                probe.branch == epoch::ReadSourceProjection::Branch::kHint);
  };
  check();
  TablePropertiesCollection properties;
  ASSERT_OK(
      db->GetPropertiesOfAllTables(db->DefaultColumnFamily(), &properties));
  ASSERT_GE(properties.size(), 3U);
  for (const auto& file : properties) {
    EXPECT_EQ(2U, file.second->format_version);
    EXPECT_EQ(0U, file.second->filter_size);
    EXPECT_EQ(0U, file.second->index_size);
    EXPECT_EQ(0U, file.second->user_collected_properties.count(
                      "epoch.route_side.v1"));
  }
  ReadOptions history;
  history.snapshot = before;
  std::string value;
  ASSERT_OK(db->Get(history, "a", &value));
  EXPECT_EQ("old-a", value);
  ASSERT_OK(db->Get(history, "z", &value));
  EXPECT_EQ("old-z", value);
  // Exercise the actual Route compaction output planner and Version install;
  // the snapshot remains pinned while its input files are consumed.
  for (unsigned i = 0; i < 2; ++i) {
    ASSERT_OK(db->Put(write, "z", "new-z"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto task = engine->TEST_PlanNextTask();
  ASSERT_NE(nullptr, task);
  const auto pinned_source_snapshot = engine->current_snapshot();
  const uint64_t zroute = engine->partition_map().AssignStableRoute("z");
  const auto pinned_source_image = pinned_source_snapshot->route_state(zroute)->read_source;
  const auto pinned_files = pinned_source_image->CanonicalFiles();
  ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
  EXPECT_EQ(pinned_files, pinned_source_image->CanonicalFiles());
  check();
  ASSERT_OK(db->Get(history, "a", &value));
  EXPECT_EQ("old-a", value);
  db->ReleaseSnapshot(before);
  db.reset();
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  check();
  std::unique_ptr<Iterator> iter(db->NewIterator(ReadOptions()));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ("x", iter->key().ToString());
  EXPECT_EQ("old-x", iter->value().ToString());
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ("z", iter->key().ToString());
  EXPECT_EQ("new-z", iter->value().ToString());
  iter->Next();
  EXPECT_FALSE(iter->Valid());
  EXPECT_OK(iter->status());
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ("z", iter->key().ToString());
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  EXPECT_EQ("x", iter->key().ToString());
  iter->Prev();
  EXPECT_FALSE(iter->Valid());
  EXPECT_OK(iter->status());
}

TEST_P(EpochDataCacheTest,
       CustomLatestPointCopiesValuesAndDefersVisibilityToFullReader) {
  Options options = EpochOptions(GetParam());
  RouteReadTableOptions table;
  if (GetParam()) table.block_cache = NewLRUCache(4U << 20);
  table.hash_keys = {{619, 631, 641, 643}};
  table.counters = std::make_shared<RouteReadTableCounters>();
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_latest_ownership_visibility");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), "point", "v1"));
  ASSERT_OK(db->Put(WriteOptions(), "deleted", "before-delete"));
  const Snapshot* snapshot = db->GetSnapshot();
  const auto old_sequence = db->GetLatestSequenceNumber();
  ASSERT_OK(db->Put(WriteOptions(), "point", "v2"));
  ASSERT_OK(db->Delete(WriteOptions(), "deleted"));
  const std::string long_key(600, 'x'), long_value(11000, 'v');
  ASSERT_OK(db->Put(WriteOptions(), long_key, long_value));
  ASSERT_OK(db->Flush(FlushOptions()));
  PinnableSlice saved;
  const auto before = table.counters->data_block_requests.load();
  ASSERT_OK(db->Get(ReadOptions(), db->DefaultColumnFamily(), long_key, &saved));
  ASSERT_EQ(before + 1, table.counters->data_block_requests.load());
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "point", &value));
  ASSERT_EQ("v2", value);
  ASSERT_TRUE(db->Get(ReadOptions(), "deleted", &value).IsNotFound());
  ReadOptions history;
  history.snapshot = snapshot;
  ASSERT_OK(db->Get(history, "point", &value));
  ASSERT_EQ("v1", value);
  ASSERT_OK(db->Get(history, "deleted", &value));
  ASSERT_EQ("before-delete", value);
  HidingReadCallback callback(old_sequence + 1, db->GetLatestSequenceNumber());
  PinnableSlice filtered;
  DBImpl::GetImplOptions get;
  get.column_family = db->DefaultColumnFamily();
  get.value = &filtered;
  get.callback = &callback;
  ASSERT_OK(EpochImpl(db.get())->GetImpl(ReadOptions(), "point", get));
  ASSERT_EQ("v1", filtered.ToString());
  filtered.Reset();
  ASSERT_OK(EpochImpl(db.get())->GetImpl(ReadOptions(), "deleted", get));
  ASSERT_EQ("before-delete", filtered.ToString());
  PinnableSlice batched;
  Status batched_status;
  const Slice callback_key("point");
  KeyContext key_context(db->DefaultColumnFamily(), callback_key, &batched,
                         nullptr, nullptr, &batched_status);
  autovector<KeyContext*, MultiGetContext::MAX_BATCH_SIZE> keys;
  keys.push_back(&key_context);
  EpochImpl(db.get())->MultiGetWithCallback(ReadOptions(), db->DefaultColumnFamily(),
                                          &callback, &keys);
  ASSERT_OK(batched_status);
  ASSERT_EQ("v1", batched.ToString());
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_EQ(long_value, saved.ToString());
  ASSERT_OK(DestroyDB(path, options));
}

TEST(EpochNewPathTest, CustomSourceClassAliasesMarkerAndColdRebuild) {
  Options options = EpochOptions();
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  table.hash_keys = {{101, 103, 107, 109}};
  table.source_class_bits = 0;  // Every identity deliberately shares C.
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("source_class_marker");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  ASSERT_OK(db->Put(WriteOptions(), "victim", "old"));
  ASSERT_OK(db->Put(WriteOptions(), "live", "one"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto singleton_image = engine->current_snapshot()->route_state(0)->read_source;
  ASSERT_TRUE(singleton_image->singleton());
  ASSERT_EQ(0U, singleton_image->classes().entries());
  ASSERT_EQ(0U, singleton_image->classes().options().half_buckets);
  std::string first_value;
  ASSERT_OK(db->Get(ReadOptions(), "victim", &first_value));
  ASSERT_EQ("old", first_value);
  ASSERT_TRUE(db->Get(ReadOptions(), "absent", &first_value).IsNotFound());
  ASSERT_OK(db->Delete(WriteOptions(), "victim"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_FALSE(engine->current_snapshot()->route_state(0)->read_source->singleton());
  ASSERT_TRUE(singleton_image->singleton());
  ASSERT_EQ(epoch::ReadSourceProjection::Branch::kProven,
            singleton_image->LookupIdentity(0).branch);
  ASSERT_OK(db->Put(WriteOptions(), "live", "two"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "other", "three"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto old_image = engine->current_snapshot()->route_state(0)->read_source;
  ASSERT_NE(nullptr, old_image);
  EXPECT_EQ(epoch::ReadSourceProjection::Branch::kProven,
            old_image->LookupIdentity(0).branch);
  const auto source_memory = engine->GetReadSourceMemoryUsage();
  ASSERT_GT(source_memory.scopes, 0U);
  // Empty/singleton scopes deliberately allocate no class slots. The actual
  // flush/compaction timing can leave either representation here.
  if (source_memory.multi_source_scopes && !source_memory.untrusted_scopes) {
    ASSERT_GT(source_memory.classes, 0U);
  }
  ASSERT_GE(source_memory.slots, source_memory.classes);
  ASSERT_GT(source_memory.current_referenced_bytes, 0U);
  ASSERT_GT(source_memory.arena_live_bytes, 0U);
  ASSERT_GE(source_memory.arena_peak_bytes, source_memory.arena_live_bytes);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "live", &value));
  EXPECT_EQ("two", value);
  EXPECT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
  auto task = engine->TEST_PlanNextTask();
  ASSERT_NE(nullptr, task);
  ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
  const auto image = engine->current_snapshot()->route_state(0)->read_source;
  ASSERT_NE(nullptr, image);
  EXPECT_EQ(image->CanonicalFiles().empty() ?
                epoch::ReadSourceProjection::Branch::kCleanMiss :
                epoch::ReadSourceProjection::Branch::kRetired,
            image->LookupIdentity(0).branch);
  EXPECT_EQ(epoch::ReadSourceProjection::Branch::kProven,
            old_image->LookupIdentity(0).branch);
  ASSERT_OK(db->Get(ReadOptions(), "live", &value));
  EXPECT_EQ("two", value);
  EXPECT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  EXPECT_EQ(epoch::ReadSourceProjection::Branch::kCleanMiss,
            engine->current_snapshot()->route_state(0)->read_source->LookupIdentity(0).branch);
  ASSERT_OK(db->Get(ReadOptions(), "live", &value));
  EXPECT_EQ("two", value);
  ASSERT_OK(db->Get(ReadOptions(), "other", &value));
  EXPECT_EQ("three", value);
  EXPECT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
  db.reset();
  table.source_class_bits = 1;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  raw = nullptr;
  EXPECT_TRUE(OpenEpochDB(options, path, &raw).IsInvalidArgument());
  EXPECT_EQ(nullptr, raw);
}

TEST(EpochNewPathTest, CustomMemoryNormalizationRejectsRepeatedPhysicalKeys) {
  Options options = EpochOptions();
  options.max_open_files = -1;
  RouteReadTableOptions table;
  table.hash_keys = {{331, 337, 347, 349}};
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_memory_normalization");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), "same", "one"));
  ASSERT_OK(db->Put(WriteOptions(), "stable", "base"));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* engine = EpochImpl(db.get())->epoch_engine();
  auto memory = engine->GetReadSourceMemoryUsage();
  ASSERT_EQ(0U, memory.missing_resident_reader_files);
  ASSERT_TRUE(memory.unique_upper_keys_proven);
  ASSERT_EQ(2U, memory.unique_upper_keys);
  ASSERT_GT(memory.current_reader_partial_bytes, 0U);
  ASSERT_OK(db->Put(WriteOptions(), "same", "two"));
  ASSERT_OK(db->Flush(FlushOptions()));
  memory = engine->GetReadSourceMemoryUsage();
  ASSERT_EQ(0U, memory.missing_resident_reader_files);
  ASSERT_EQ(3U, memory.physical_point_members);
  ASSERT_FALSE(memory.unique_upper_keys_proven);
  ASSERT_EQ(0U, memory.unique_upper_keys);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST_P(EpochDataCacheTest, CustomSourceConcurrentFlushAndPinnedHistory) {
  Options options = EpochOptions(GetParam());
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  if (GetParam()) table.block_cache = NewLRUCache(4U << 20);
  table.hash_keys = {{211, 223, 227, 229}};
  table.source_class_bits = 0;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_source_concurrent");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), "changing", "v0"));
  ASSERT_OK(db->Put(WriteOptions(), "stable", "stable-value"));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* engine = EpochImpl(db.get())->epoch_engine();
  const auto pinned = engine->current_snapshot();
  const auto pinned_image = pinned->route_state(0)->read_source;
  const auto pinned_files = pinned_image->CanonicalFiles();
  const auto pinned_probe = pinned_image->LookupIdentity(0);
  const Snapshot* snapshot = db->GetSnapshot();
  ReadOptions history;
  history.snapshot = snapshot;
  auto* impl = EpochImpl(db.get());
  auto* cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
  const auto release_version = [impl, cfd](SuperVersion* sv) {
    impl->ReturnAndCleanupSuperVersion(cfd, sv);
  };
  std::unique_ptr<SuperVersion, decltype(release_version)> pinned_version(
      impl->GetAndRefSuperVersion(cfd), release_version);
  const auto* pinned_storage = pinned_version->current->storage_info();
  ASSERT_FALSE(pinned_files.empty());
  const auto* pinned_meta =
      pinned_storage->GetFileMetaDataByNumber(pinned_files.front());
  ASSERT_NE(nullptr, pinned_meta);
  const auto pinned_lookup_bytes =
      pinned_storage->DenseFileMetadataAllocatedBytes();
  ASSERT_GT(pinned_lookup_bytes, 0U);
  std::atomic<bool> done{false};
  std::atomic<unsigned> failures{0};
  std::atomic<uint64_t> reads{0};
  std::array<std::atomic<unsigned>, 4> observed{};
  for (auto& seen : observed) seen.store(0, std::memory_order_relaxed);
  std::atomic<unsigned> published{0};
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < observed.size(); ++t) {
    readers.emplace_back([&, t] {
      do {
        const unsigned generation = published.load(std::memory_order_acquire);
        std::string value;
        PinnableSlice pinned_value;
        if (!engine->Get(ReadOptions(), pinned_version.get(),
                         snapshot->GetSequenceNumber(), true, "changing",
                         &pinned_value, nullptr).ok() || pinned_value.ToString() != "v0")
          ++failures;
        if (!db->Get(history, "changing", &value).ok() || value != "v0") ++failures;
        if (!db->Get(ReadOptions(), "stable", &value).ok() || value != "stable-value")
          ++failures;
        if (!db->Get(ReadOptions(), "changing", &value).ok() ||
            value.empty() || value[0] != 'v') ++failures;
        if (!db->Get(ReadOptions(), "missing", &value).IsNotFound()) ++failures;
        ++reads;
        observed[t].store(generation, std::memory_order_release);
      } while (!done.load(std::memory_order_acquire));
    });
  }
  Status write_status;
  for (unsigned version = 1; version <= 12; ++version) {
    write_status = db->Put(WriteOptions(), "changing", "v" + std::to_string(version));
    if (write_status.ok()) write_status = db->Flush(FlushOptions());
    if (!write_status.ok()) break;
    published.store(version, std::memory_order_release);
    // Every reader must observe each committed publication, while continuing
    // old-snapshot reads. This is actual threaded publication, not an editor
    // remap model or repeated reads of a single frozen generation.
    for (auto& seen : observed)
      while (seen.load(std::memory_order_acquire) < version) std::this_thread::yield();
  }
  done.store(true, std::memory_order_release);
  for (auto& reader : readers) reader.join();
  ASSERT_EQ(pinned_meta,
            pinned_storage->GetFileMetaDataByNumber(pinned_files.front()));
  ASSERT_EQ(pinned_lookup_bytes,
            pinned_storage->DenseFileMetadataAllocatedBytes());
  const auto lookup_memory = engine->GetReadSourceMemoryUsage();
  ASSERT_GE(lookup_memory.live_version_file_lookup_bytes,
            lookup_memory.current_file_lookup_bytes + pinned_lookup_bytes +
                2 * lookup_memory.file_lookup_object_bytes_per_version);
  pinned_version.reset();
  db->ReleaseSnapshot(snapshot);
  ASSERT_OK(write_status);
  ASSERT_EQ(0U, failures.load());
  ASSERT_GE(reads.load(), 48U);
  EXPECT_EQ(pinned_files, pinned_image->CanonicalFiles());
  EXPECT_EQ(pinned_probe.branch, pinned_image->LookupIdentity(0).branch);
  EXPECT_EQ(pinned_probe.file_number, pinned_image->LookupIdentity(0).file_number);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "changing", &value));
  ASSERT_EQ("v12", value);
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), "changing", &value));
  ASSERT_EQ("v12", value);
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  ASSERT_EQ("stable-value", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

#ifndef NDEBUG
TEST_P(EpochDataCacheTest,
       CustomSstReadKeepsCapturedSequenceAcrossConcurrentMemtableWrites) {
  Options options = EpochOptions(GetParam());
  RouteReadTableOptions table;
  if (GetParam()) table.block_cache = NewLRUCache(4U << 20);
  table.hash_keys = {{647, 653, 659, 661}};
  table.counters = std::make_shared<RouteReadTableCounters>();
  options.table_factory.reset(NewRouteReadTableFactory(table));
  for (bool range : {false, true}) {
    const auto path = TestPath(range ? "custom_latest_empty_range" : "custom_latest_empty_point");
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    ASSERT_OK(db->Put(WriteOptions(), "point", "sst"));
    ASSERT_OK(db->Flush(FlushOptions()));
    auto* impl = EpochImpl(db.get());
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(db->DefaultColumnFamily())->cfd();
    SuperVersion* pinned = impl->GetAndRefSuperVersion(cfd);
    const bool empty = pinned->mem->IsEmpty() && pinned->imm->IsEmpty();
    impl->ReturnAndCleanupSuperVersion(cfd, pinned);
    ASSERT_TRUE(empty);
    std::mutex mu;
    std::condition_variable cv;
    bool checked = false, written = false, entered = false, timed_out = false;
    Status write_status;
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("EpochEngine::SstRead:AfterMemtables", [&](void*) {
      std::unique_lock<std::mutex> lock(mu);
      entered = checked = true;
      cv.notify_all();
      if (!cv.wait_for(lock, std::chrono::seconds(5), [&] { return written; }))
        timed_out = true;
    });
    sync->EnableProcessing();
    std::thread writer([&] {
      {
        std::unique_lock<std::mutex> lock(mu);
        if (!cv.wait_for(lock, std::chrono::seconds(5), [&] { return checked; })) {
          timed_out = true;
          return;
        }
      }
      write_status = range
          ? db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "p", "q")
          : db->Put(WriteOptions(), "point", "memtable");
      std::lock_guard<std::mutex> lock(mu);
      written = true;
      cv.notify_all();
    });
    PinnableSlice saved;
    const auto before = table.counters->data_block_requests.load();
    const Status read = db->Get(ReadOptions(), db->DefaultColumnFamily(), "point", &saved);
    writer.join();
    sync->DisableProcessing();
    sync->ClearAllCallBacks();
    ASSERT_FALSE(timed_out);
    ASSERT_TRUE(entered);
    ASSERT_OK(write_status);
    ASSERT_OK(read);
    EXPECT_EQ("sst", saved.ToString());  // write happened after this read's seq
    EXPECT_EQ(before + 1, table.counters->data_block_requests.load());
    std::string current;
    if (range) {
      EXPECT_TRUE(db->Get(ReadOptions(), "point", &current).IsNotFound());
    } else {
      ASSERT_OK(db->Get(ReadOptions(), "point", &current));
      EXPECT_EQ("memtable", current);  // active memtable must disable shortcut
      EXPECT_EQ(before + 1, table.counters->data_block_requests.load());
    }
    db.reset();
    EXPECT_EQ("sst", saved.ToString());
    ASSERT_OK(DestroyDB(path, options));
  }
}

TEST_P(EpochDataCacheTest,
       CustomNegativeDefersGetContextAndRangeStillDeletesPoint) {
  Options options = EpochOptions(GetParam());
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  if (GetParam()) table.block_cache = NewLRUCache(4U << 20);
  table.hash_keys = {{337, 347, 349, 353}};
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_deferred_context");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(db->Put(WriteOptions(), "stable", "before"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  std::atomic<unsigned> contexts{0};
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::GetContext:Create", [&](void*) { ++contexts; });
  sync->EnableProcessing();
  bool fully_rejected = false;
  std::string value;
  for (unsigned i = 0; i < 16 && !fully_rejected; ++i) {
    contexts.store(0);
    EXPECT_TRUE(db->Get(ReadOptions(), "missing-" + std::to_string(i), &value).IsNotFound());
    fully_rejected = contexts.load() == 0;
  }
  EXPECT_TRUE(fully_rejected);
  contexts.store(0);
  EXPECT_OK(db->Get(ReadOptions(), "stable", &value));
  EXPECT_EQ("before", value);
  EXPECT_EQ(0U, contexts.load());  // proven ordinary hit owns its copied value
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db->Flush(FlushOptions()));
  contexts.store(0);
  sync->SetCallBack("EpochEngine::GetContext:Create", [&](void*) { ++contexts; });
  sync->EnableProcessing();
  const auto deleted = db->Get(ReadOptions(), "stable", &value);
  const auto missing = db->Get(ReadOptions(), "range-missing", &value);
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_TRUE(deleted.IsNotFound());
  ASSERT_TRUE(missing.IsNotFound());
  ASSERT_EQ(2U, contexts.load());  // range evidence forces one context per Get
  ReadOptions history;
  history.snapshot = snapshot;
  ASSERT_OK(db->Get(history, "stable", &value));
  ASSERT_EQ("before", value);
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST(EpochNewPathTest, CustomSourceParallelScopesKeepPinnedPublicationAndReopen) {
  Options options = EpochOptions();
  options.write_buffer_size = 16 << 20;
  options.max_background_jobs = 8;
  options.max_background_compactions = 4;
  options.max_background_flushes = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  RouteReadTableOptions table;
  table.hash_keys = {{311, 313, 317, 331}};
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_source_parallel_scopes");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  std::vector<std::string> keys;
  for (unsigned scope = 0; scope < 4; ++scope)
    for (unsigned i = 0; i < 64; ++i) {
      keys.push_back(std::string(1, static_cast<char>(16 + scope * 64)) +
                     "key-" + std::to_string(i));
      ASSERT_OK(db->Put(WriteOptions(), keys.back(), "before"));
    }
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* engine = EpochImpl(db.get())->epoch_engine();
  auto pinned = engine->current_snapshot();
  ASSERT_EQ(4U, pinned->route_count());
  std::vector<std::vector<uint64_t>> pinned_files;
  for (uint32_t scope = 0; scope < 4; ++scope) {
    ASSERT_NE(nullptr, pinned->route_state(scope)->read_source);
    pinned_files.push_back(pinned->route_state(scope)->read_source->CanonicalFiles());
  }
  const Snapshot* snapshot = db->GetSnapshot();
  for (const auto& key : keys) ASSERT_OK(db->Put(WriteOptions(), key, "after"));
  std::mutex mutex;
  std::condition_variable cv;
  std::set<std::thread::id> threads;
  std::set<uint32_t> scopes;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::ReadSourceFlush:BuildScope", [&](void* scope) {
    std::unique_lock<std::mutex> lock(mutex);
    threads.insert(std::this_thread::get_id());
    scopes.insert(*static_cast<uint32_t*>(scope));
    cv.notify_all();
    // An actual helper must enter while the first editor is paused. Bound
    // the wait so a regression to serial execution fails instead of hanging.
    cv.wait_for(lock, std::chrono::seconds(2), [&] { return threads.size() >= 2; });
  });
  sync->EnableProcessing();
  const auto status = db->Flush(FlushOptions());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_GE(threads.size(), 2U);
  ASSERT_EQ(4U, scopes.size());
  ReadOptions history;
  history.snapshot = snapshot;
  std::string value;
  for (const auto& key : keys) {
    ASSERT_OK(db->Get(ReadOptions(), key, &value));
    ASSERT_EQ("after", value);
    ASSERT_OK(db->Get(history, key, &value));
    ASSERT_EQ("before", value);
  }
  for (uint32_t scope = 0; scope < 4; ++scope)
    ASSERT_EQ(pinned_files[scope], pinned->route_state(scope)->read_source->CanonicalFiles());
  db->ReleaseSnapshot(snapshot);
  pinned.reset();
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (const auto& key : keys) {
    ASSERT_OK(db->Get(ReadOptions(), key, &value));
    ASSERT_EQ("after", value);
  }
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}
#endif

#ifndef NDEBUG
Options CrashReadTableOptions() {
  Options options = EpochOptions();
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  table.hash_keys = {{271, 277, 281, 283}};
  table.source_class_bits = 0;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  return options;
}

// Fresh exec avoids inheriting Env/background-thread locks across a fork.
// This helper is only invoked by the explicit crash parent, not Custom* runs.
TEST(EpochNewPathTest, ReadSourceCrashWorker) {
  const char* directory = getenv("ROUTE_READ_CRASH_DB");
  const char* cut = getenv("ROUTE_READ_CRASH_POINT");
  if (!directory || !cut) return;
  Options options = CrashReadTableOptions();
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, directory, &raw));
  std::unique_ptr<DB> db(raw);
  EpochImpl(db.get())->epoch_engine()->StopCompactionThread();
  WriteOptions write;
  write.sync = true;
  ASSERT_OK(db->Put(write, "updated", "before"));
  ASSERT_OK(db->Put(write, "kept", "kept-value"));
  ASSERT_OK(db->Put(write, "victim", "before"));
  ASSERT_OK(db->Put(write, "range-key", "before"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(write, "updated", "after"));
  ASSERT_OK(db->Delete(write, "victim"));
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), "range", "range~"));
  auto* sync = SyncPoint::GetInstance();
  const std::string point(cut);
  sync->SetCallBack(point, [point](void* argument) {
    if (argument && point.find("RouteReadTableBuilder::") == 0) {
      // Materialize the partial/complete SST bytes in the OS before process
      // death. This is a test-only flush, with no production extra sync.
      auto status = static_cast<WritableFileWriter*>(argument)->Flush();
      if (!status.ok()) _exit(87);
    }
    _exit(86);
  });
  sync->EnableProcessing();
  const Status flushed = db->Flush(FlushOptions());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(flushed);
  FAIL() << "Crash cut was not reached: " << point;
}

TEST(EpochNewPathTest, CustomSourceCrashCutsRecoverManifestAndSyncedWal) {
  const std::vector<std::string> cuts = {
      "RouteReadTableBuilder::BeforeFooter",
      "RouteReadTableBuilder::AfterFooter",
      "EpochEngine::FlushBatchFinalize:InjectFailure",
      "VersionSet::LogAndApply:WriteManifestStart",
      "VersionSet::LogAndApply:WriteManifestDone"};
  for (size_t i = 0; i < cuts.size(); ++i) {
    SCOPED_TRACE(cuts[i]);
    const auto directory = TestPath("custom_source_crash") + "-" + std::to_string(i);
    Options options = CrashReadTableOptions();
    ASSERT_OK(DestroyDB(directory, options));
    std::vector<std::string> environment;
    for (char** variable = ::environ; *variable; ++variable) {
      const std::string entry(*variable);
      if (entry.find("ROUTE_READ_CRASH_DB=") != 0 &&
          entry.find("ROUTE_READ_CRASH_POINT=") != 0)
        environment.push_back(entry);
    }
    environment.push_back("ROUTE_READ_CRASH_DB=" + directory);
    environment.push_back("ROUTE_READ_CRASH_POINT=" + cuts[i]);
    std::vector<char*> envp;
    for (auto& entry : environment) envp.push_back(entry.data());
    envp.push_back(nullptr);
    char executable[] = "/proc/self/exe";
    char filter[] = "--gtest_filter=EpochNewPathTest.ReadSourceCrashWorker";
    char* argv[] = {executable, filter, nullptr};
    pid_t child = 0;
    ASSERT_EQ(0, posix_spawn(&child, executable, nullptr, nullptr, argv, envp.data()));
    int status = 0;
    ASSERT_EQ(child, waitpid(child, &status, 0));
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(86, WEXITSTATUS(status));
    options.create_if_missing = false;
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, directory, &raw));
    std::unique_ptr<DB> db(raw);
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "updated", &value));
    ASSERT_EQ("after", value);
    ASSERT_OK(db->Get(ReadOptions(), "kept", &value));
    ASSERT_EQ("kept-value", value);
    ASSERT_TRUE(db->Get(ReadOptions(), "victim", &value).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), "range-key", &value).IsNotFound());
    ASSERT_TRUE(db->Get(ReadOptions(), "missing", &value).IsNotFound());
    TablePropertiesCollection properties;
    ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
    for (const auto& file : properties) {
      ASSERT_EQ(0U, file.second->filter_size);
      ASSERT_EQ(0U, file.second->index_size);
      ASSERT_EQ(0U, file.second->user_collected_properties.count("epoch.route_side.v1"));
    }
    db.reset();
    ASSERT_OK(DestroyDB(directory, options));
  }
}

TEST(EpochNewPathTest, CustomSourceFlushFailureKeepsPinnedImageAndRetries) {
  Options options = EpochOptions();
  options.write_buffer_size = 1 << 20;
  RouteReadTableOptions table;
  table.hash_keys = {{233, 239, 241, 251}};
  table.source_class_bits = 0;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("custom_source_flush_retry");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  ASSERT_OK(db->Put(WriteOptions(), "stable", "before"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const auto base = engine->current_snapshot();
  const auto base_image = base->route_state(0)->read_source;
  const auto base_files = base_image->CanonicalFiles();
  const Snapshot* snapshot = db->GetSnapshot();
  ASSERT_OK(db->Put(WriteOptions(), "stable", "after"));
  std::atomic<unsigned> injections{0};
  std::atomic<bool> changed_before_commit{false};
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::FlushBatchFinalize:InjectFailure", [&](void* arg) {
    if (injections.fetch_add(1) == 0) {
      changed_before_commit = engine->current_snapshot()->route_state(0)->read_source != base_image;
      *static_cast<Status*>(arg) = Status::IOError("custom source publication failure");
    }
  });
  sync->EnableProcessing();
  const Status flushed = db->Flush(FlushOptions());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(flushed);
  ASSERT_GE(injections.load(), 1U);
  ASSERT_FALSE(changed_before_commit.load());
  ASSERT_EQ(base_files, base_image->CanonicalFiles());
  ASSERT_EQ(epoch::ReadSourceProjection::Branch::kProven, base_image->LookupIdentity(0).branch);
  std::string value;
  ReadOptions history;
  history.snapshot = snapshot;
  ASSERT_OK(db->Get(history, "stable", &value));
  ASSERT_EQ("before", value);
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  ASSERT_EQ("after", value);
  db->ReleaseSnapshot(snapshot);
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  ASSERT_EQ("after", value);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}
#endif

TEST(EpochNewPathTest, FlushAndReopenUsesReadCapsules) {
  const std::string path = TestPath("reopen");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "alpha", "one"));
  ASSERT_OK(db->Put(WriteOptions(), "beta", "two"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "alpha", &value));
  EXPECT_EQ(value, "one");
  db.reset();
  Options options = EpochOptions();
  options.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  const auto source = impl->epoch_engine()->GetReadSourceMemoryUsage();
  EXPECT_GT(source.scopes, 0U);
  EXPECT_GT(source.arena_live_bytes, 0U);
  ASSERT_OK(db->Get(ReadOptions(), "beta", &value));
  EXPECT_EQ(value, "two");
}

TEST(EpochNewPathTest, ManifestRolloverPreservesPlacementAcrossRepeatedOpen) {
  const std::string path = TestPath("manifest_rollover_placement");
  Options options = EpochOptions();
  options.max_manifest_file_size = 1;
  ASSERT_OK(DestroyDB(path, options));
  for (int pass = 0; pass < 4; ++pass) {
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    for (int key = 0; key < pass; ++key) {
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(), "rollover-" + std::to_string(key), &value));
      ASSERT_EQ(value, "value-" + std::to_string(key));
    }
    ASSERT_OK(db->Put(WriteOptions(), "rollover-" + std::to_string(pass),
                      "value-" + std::to_string(pass)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
}

void VerifyFastPhysicalLifecycle(bool overwrite) {
  const std::string path = TestPath(overwrite ? "overwrite_lifecycle_fast"
                                            : "physical_lifecycle_fast");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 2;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.write_buffer_size = 4 << 20;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  struct SamplingGuard {
    SamplingGuard() { epoch::SetEpochGetStatsSamplingShift(0); }
    ~SamplingGuard() { epoch::SetEpochGetStatsSamplingShift(10); }
  } sampling;
  std::map<std::string, std::string> expected;
  bool saw_sink = false;
  bool reopened = false;
  auto verify = [&]() {
    saw_sink = saw_sink || engine->sink_count() > 0;
    // Exhaustive lifecycle validation belongs in this test, never in the
    // production flush/compaction publication path.
    std::set<uint64_t> routes;
    for (const auto& entry : expected) {
      routes.insert(engine->partition_map().AssignStableRoute(entry.first));
    }
    for (uint64_t route : routes) {
      const auto* state = engine->TEST_RouteState(route);
      ASSERT_NE(state, nullptr);
      ASSERT_NE(state->read_source, nullptr);
      EXPECT_EQ(state->read_source->singleton(),
                state->read_source->CanonicalFiles().size() == 1);
    }
    epoch::SetEpochGetStatsSamplingShift(0);
    const auto before = engine->GetMetrics();
    const auto fallback = epoch::EpochFallbackGets();
    for (const auto& entry : expected) {
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
      ASSERT_EQ(value, entry.second);
    }
    const auto after = engine->GetMetrics();
    if (!saw_sink || reopened) {
      // Fast path is the invariant while no sink has sealed any fingerprint
      // class, and again after reopen rebuilds the route table from live
      // files (the in-process markers do not survive recovery).
      EXPECT_LE((epoch::EpochFallbackGets() - fallback) * 100,
                expected.size());
      EXPECT_GE((after.get_source_proven - before.get_source_proven +
                 after.get_probe_clean_miss - before.get_probe_clean_miss +
                 after.get_bottom_sst_probes - before.get_bottom_sst_probes +
                 after.get_authoritative_miss - before.get_authoritative_miss) * 100,
                expected.size() * 99);
    }
    EXPECT_EQ(after.get_source_ordered_fallback, before.get_source_ordered_fallback);
  };
  for (int batch = 0; batch < 16; ++batch) {
    for (int i = 0; i < 256; ++i) {
      std::string key(1, static_cast<char>((i % 4) * 64 + 1));
      key += "key-" + std::to_string(overwrite ? i : batch * 256 + i);
      const std::string value = "value-" + std::to_string(batch * 256 + i);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    }
    ASSERT_OK(db->Flush(FlushOptions()));
    verify();
    for (int step = 0; step < 16; ++step) {
      auto task = engine->TEST_PlanNextTask();
      if (task == nullptr) break;
      ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
      verify();
    }
  }
  for (int step = 0; step < 64; ++step) {
    auto task = engine->TEST_PlanNextTask();
    if (task == nullptr) break;
    ASSERT_OK(engine->TEST_StressExecuteTask(std::move(task)));
    verify();
  }
  ASSERT_GT(engine->compaction_count(), 0U);
  ASSERT_GT(engine->sink_count(), 0U);
  db.reset();
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  reopened = true;
  verify();

  if (!overwrite) {
    // A key whose current-version file range is in bottom and is not covered
    // by any upper file must use the bottom latest-point entry point. Its
    // owned value can return without constructing the generic GetContext.
    auto snapshot = engine->current_snapshot();
    const Comparator* ucmp = BytewiseComparator();
    auto covers = [&](const epoch::SstRef& file, const Slice& user_key) {
      if (file.smallest_internal_key.empty() ||
          file.largest_internal_key.empty()) {
        return false;
      }
      const Slice smallest = ExtractUserKey(Slice(file.smallest_internal_key));
      const Slice largest = ExtractUserKey(Slice(file.largest_internal_key));
      return ucmp->Compare(user_key, smallest) >= 0 &&
             ucmp->Compare(user_key, largest) <= 0;
    };
    bool checked_bottom_direct = false;
    for (const auto& entry : expected) {
      const Slice user_key(entry.first);
      const uint64_t route = engine->partition_map().AssignStableRoute(user_key);
      if (snapshot->FindBottomFile(route, *ucmp, user_key) == nullptr) continue;
      bool upper_range_may_cover = false;
      for (uint32_t level = 0; level < snapshot->num_levels(); ++level) {
        const auto& files = snapshot->PartitionFiles(
            level, snapshot->PathPartition(route, level));
        for (const auto& file : files) {
          upper_range_may_cover |= covers(file, user_key);
        }
      }
      if (upper_range_may_cover) continue;

      std::string actual;
      Status get_status;
#ifndef NDEBUG
      std::atomic<unsigned> contexts{0};
      auto* sync = SyncPoint::GetInstance();
      sync->SetCallBack("EpochEngine::GetContext:Create",
                        [&](void*) { ++contexts; });
      sync->EnableProcessing();
      get_status = db->Get(ReadOptions(), entry.first, &actual);
      sync->DisableProcessing();
      sync->ClearAllCallBacks();
      EXPECT_EQ(0U, contexts.load());
#else
      get_status = db->Get(ReadOptions(), entry.first, &actual);
#endif
      ASSERT_OK(get_status);
      EXPECT_EQ(entry.second, actual);
      checked_bottom_direct = true;
      break;
    }
    EXPECT_TRUE(checked_bottom_direct)
        << "test fixture did not expose a latest key in bottom";
  }
}

TEST(EpochNewPathTest, FlushedKeysStayFastAcrossScatterSinkAndReopen) {
  VerifyFastPhysicalLifecycle(false);
}

TEST(EpochNewPathTest, OverwrittenKeysStayFastAcrossScatterSinkAndReopen) {
  VerifyFastPhysicalLifecycle(true);
}

TEST(EpochNewPathTest, LatestPointOperationWinsAfterSecondFlush) {
  const std::string path = TestPath("overwrite");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "same", "old"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "same", "new"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "same", &value));
  EXPECT_EQ(value, "new");
}

TEST(EpochNewPathTest, DeleteRangeKeepsUncoveredPointVisible) {
  const std::string path = TestPath("range");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "a", "A"));
  ASSERT_OK(db->Put(WriteOptions(), "b", "B"));
  ASSERT_OK(db->Put(WriteOptions(), "c", "C"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a",
                            "c"));
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_FALSE(engine->current_snapshot()->TombstoneSsts().empty());
  std::string value;
  EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "c", &value));
  EXPECT_EQ(value, "C");
}

TEST(EpochNewPathTest, MultiRouteBatchFlushesAndReopens) {
  const std::string path = TestPath("multiroute");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "route-key-" + std::to_string(i),
                      "value-" + std::to_string(i)));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();
  Options options = EpochOptions();
  options.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (int i = 0; i < 64; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "route-key-" + std::to_string(i),
                      &value));
    EXPECT_EQ(value, "value-" + std::to_string(i));
  }
}

TEST(EpochNewPathTest, PointDeleteRemovesValue) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("point_delete"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "k", "v"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Delete(WriteOptions(), "k"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; EXPECT_TRUE(db->Get(ReadOptions(), "k", &v).IsNotFound());
}

TEST(EpochNewPathTest, EmptyValueRoundTrips) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("empty_value"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "empty", ""));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; ASSERT_OK(db->Get(ReadOptions(), "empty", &v));
  EXPECT_TRUE(v.empty());
}

TEST(EpochNewPathTest, BatchAtomicValuesVisible) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("batch"), &db);
  WriteBatch b;
  b.Put(db->DefaultColumnFamily(), "a", "1");
  b.Put(db->DefaultColumnFamily(), "b", "2");
  b.Delete(db->DefaultColumnFamily(), "a");
  ASSERT_OK(db->Write(WriteOptions(), &b));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; EXPECT_TRUE(db->Get(ReadOptions(), "a", &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "b", &v)); EXPECT_EQ(v, "2");
}

TEST(EpochNewPathTest, SnapshotRangeInMemtableCoversFlushedPoint) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("snapshot_mem_range"), &db);
  const WriteOptions write;
  ASSERT_OK(db->Put(write, "b", "old"));
  ASSERT_OK(db->Put(write, "d", "edge"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ReadOptions before, after;
  before.snapshot = db->GetSnapshot();
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), "b", "d"));
  after.snapshot = db->GetSnapshot();
  ASSERT_OK(db->Put(write, "b", "new"));

  for (int i = 0; i < 2; ++i) {
    std::string value;
    ASSERT_OK(db->Get(before, "b", &value));
    EXPECT_EQ(value, "old");
    EXPECT_TRUE(db->Get(after, "b", &value).IsNotFound());
    ASSERT_OK(db->Get(after, "d", &value));
    EXPECT_EQ(value, "edge");
    std::vector<std::string> values;
    auto statuses = db->MultiGet(after, {Slice("b"), Slice("d")}, &values);
    ASSERT_EQ(statuses.size(), 2U);
    ASSERT_EQ(values.size(), 2U);
    EXPECT_TRUE(statuses[0].IsNotFound());
    ASSERT_OK(statuses[1]);
    EXPECT_EQ(values[1], "edge");
    ASSERT_OK(db->Get(ReadOptions(), "b", &value));
    EXPECT_EQ(value, "new");
    if (i == 0) {
      ASSERT_OK(db->Flush(FlushOptions()));
    }
  }
  db->ReleaseSnapshot(after.snapshot);
  db->ReleaseSnapshot(before.snapshot);
}

TEST(EpochNewPathTest, RangeEndIsExclusive) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("range_exclusive"), &db);
  for (const char* k : {"a", "b", "c", "d"}) ASSERT_OK(db->Put(WriteOptions(), k, k));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "b", "d"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; ASSERT_OK(db->Get(ReadOptions(), "a", &v));
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &v).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "c", &v).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "d", &v)); EXPECT_EQ(v, "d");
}

TEST(EpochNewPathTest, RangeDeleteThenPointPutWins) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("range_reinsert"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "m", "old")); ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db->Put(WriteOptions(), "m", "new")); ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; ASSERT_OK(db->Get(ReadOptions(), "m", &v)); EXPECT_EQ(v, "new");
}

TEST(EpochNewPathTest, PointAndRangeDeleteInSameFlushUseNewestOperation) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("same_flush_range"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "a", "A"));
  ASSERT_OK(db->Put(WriteOptions(), "b", "B"));
  ASSERT_OK(db->Put(WriteOptions(), "z", "Z"));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a",
                            "c"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "z", &value));
  EXPECT_EQ(value, "Z");
  const std::string path = TestPath("same_flush_range");
  db.reset();
  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "z", &value));
  EXPECT_EQ(value, "Z");
}

TEST(EpochNewPathTest, RepeatedFlushesPreserveAllKeys) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("repeated_flush"), &db);
  for (int i = 0; i < 8; ++i) {
    std::string k = "k" + std::to_string(i);
    ASSERT_OK(db->Put(WriteOptions(), k, std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  for (int i = 0; i < 8; ++i) { std::string v; Status s = db->Get(ReadOptions(), "k" + std::to_string(i), &v); ASSERT_OK(s) << "missing index " << i; EXPECT_EQ(v, std::to_string(i)); }
}

TEST(EpochNewPathTest, FullStageWindowScattersWithoutNextFlush) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("immediate_scatter"), &db);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "scatter-" + std::to_string(i), "v"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(5000));
  EXPECT_TRUE(impl->epoch_engine()->TEST_CoordinatorIdle());
  EXPECT_GT(impl->epoch_engine()->sink_count(), 0U);
  for (int i = 0; i < 4; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "scatter-" + std::to_string(i), &value));
    EXPECT_EQ(value, "v");
  }
}

TEST(EpochNewPathTest, MultipleStageWindowsBuildAndPublishInOrder) {
  const std::string path = TestPath("multiple_windows");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();

  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "multi-window-" + std::to_string(i),
                      "v" + std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto first = engine->TEST_PlanNextTask();
  ASSERT_NE(first, nullptr);
  ASSERT_EQ(first->merge_inputs.size(), 4U);
  ASSERT_OK(engine->TEST_StressExecuteTask(std::move(first)));
  auto second = engine->TEST_PlanNextTask();
  ASSERT_NE(second, nullptr);
  ASSERT_EQ(second->merge_inputs.size(), 4U);
  ASSERT_OK(engine->TEST_StressExecuteTask(std::move(second)));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (int i = 0; i < 8; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "multi-window-" + std::to_string(i),
                      &value));
    EXPECT_EQ(value, "v" + std::to_string(i));
  }
}

TEST(EpochNewPathTest, ScatterBuildFailureKeepsWindowRetryable) {
#ifndef NDEBUG
  const std::string path = TestPath("scatter_failure");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 2;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "scatter-fail-" + std::to_string(i),
                      "v"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  bool inject = true;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::CompactionJob:AfterRun",
                    [&inject](void* arg) {
                      if (inject) {
                        inject = false;
                        static_cast<epoch::CompactionTask*>(arg)->run_status =
                            Status::Incomplete(
                                "injected scatter build failure");
                      }
                    });
  sync->EnableProcessing();
  EXPECT_FALSE(engine->RunOneCompaction());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  // The failed closure is retained, not dropped: the files stay in the
  // published snapshot and the drain replans the same physical inputs.
  ASSERT_OK(engine->WaitForCompactionDrain(5000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (int i = 0; i < 2; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "scatter-fail-" + std::to_string(i),
                      &value));
    EXPECT_EQ(value, "v");
  }
  db.reset();
  Options reopen = options;
  reopen.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  std::string reopened_value;
  ASSERT_OK(db->Get(ReadOptions(), "scatter-fail-0", &reopened_value));
  EXPECT_EQ(reopened_value, "v");
#endif  // NDEBUG
}

TEST(EpochNewPathTest, FanoutBoundaryWindowsScatterImmediately) {
  for (uint32_t fanout : {2U, 4U, 8U, 16U}) {
    const std::string path = TestPath(
        (std::string("fanout_") + std::to_string(fanout)).c_str());
    Options options = EpochOptions();
    options.epoch_slab_options.fanout = fanout;
    options.epoch_slab_options.non_bottom_stages = 1;
    options.epoch_slab_options.target_file_size = 1 << 20;
    std::unique_ptr<DB> db;
    ASSERT_OK(DestroyDB(path, options));
    DB* raw = nullptr;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    ASSERT_NE(engine, nullptr);
    for (uint32_t i = 0; i < fanout; ++i) {
      ASSERT_OK(db->Put(WriteOptions(),
                        "boundary-" + std::to_string(fanout) + "-" +
                            std::to_string(i),
                        "v"));
      ASSERT_OK(db->Flush(FlushOptions()));
    }
    ASSERT_OK(engine->WaitForCompactionDrain(10000));
    EXPECT_TRUE(engine->TEST_CoordinatorIdle()) << "fanout=" << fanout;
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(),
                      "boundary-" + std::to_string(fanout) + "-0", &value));
    EXPECT_EQ(value, "v");
  }
}

TEST(EpochNewPathTest, RandomOperationDifferentialAcrossReopen) {
  const std::string path = TestPath("random_differential");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  std::map<std::string, std::string> expected;
  std::mt19937 rng(17);
  for (int step = 0; step < 1200; ++step) {
    const int key_id = static_cast<int>(rng() % 64);
    const std::string key = std::string("d-") + (key_id < 10 ? "0" : "") +
                            std::to_string(key_id);
    const int op = static_cast<int>(rng() % 10);
    if (op < 6) {
      const std::string value = "v-" + std::to_string(step);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    } else if (op < 9) {
      ASSERT_OK(db->Delete(WriteOptions(), key));
      expected.erase(key);
    } else {
      const int end_id = key_id + static_cast<int>(rng() % 8) + 1;
      const std::string end = std::string("d-") + (end_id < 10 ? "0" : "") +
                              std::to_string(end_id);
      ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                                key, end));
      for (auto it = expected.lower_bound(key);
           it != expected.end() && it->first < end;) {
        it = expected.erase(it);
      }
    }
    if (step % 37 == 0) {
      ASSERT_OK(db->Flush(FlushOptions()));
    }
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  for (const auto& item : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), item.first, &value));
    EXPECT_EQ(value, item.second);
  }
  db.reset();
  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  for (const auto& item : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), item.first, &value));
    EXPECT_EQ(value, item.second);
  }
}

TEST(EpochNewPathTest, CompactionPublicationFailureIsRetryable) {
#ifndef NDEBUG
  const std::string path = TestPath("compaction_failure_retry");
  Options options = EpochOptions();
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  // Disable async scheduling before generating work: the scheduled native
  // passes are eager, so a later StopCompactionThread could find the work
  // already drained. The test drives the pipeline inline on purpose.
  impl->epoch_engine()->StopCompactionThread();
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "same-route", "v" + std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  bool inject = true;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::CompactionInstall:InjectLogAndApplyFailure",
                    [&inject](void* arg) {
                      if (inject) {
                        inject = false;
                        *static_cast<Status*>(arg) =
                            Status::IOError("injected compaction publication failure");
                      }
                    });
  sync->EnableProcessing();
  const bool first = impl->epoch_engine()->RunOneCompaction();
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  EXPECT_FALSE(first);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
  EXPECT_EQ(value, "v4");
  EXPECT_TRUE(impl->epoch_engine()->RunOneCompaction());
  ASSERT_OK(db->Get(ReadOptions(), "same-route", &value));
  EXPECT_EQ(value, "v4");
#endif  // NDEBUG
}

TEST(EpochNewPathTest, FlushPublicationFailurePreservesStateAndRetries) {
#ifndef NDEBUG
  const std::string path = TestPath("flush_failure_retry");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "stable", "before"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "stable", "after"));

  bool inject = true;
  bool injected = false;
  auto* sync = SyncPoint::GetInstance();
  sync->SetCallBack("EpochEngine::FlushBatchFinalize:InjectFailure",
                    [&inject, &injected](void* arg) {
                      if (inject) {
                        inject = false;
                        injected = true;
                        *static_cast<Status*>(arg) =
                            Status::IOError("injected flush publication failure");
                      }
                    });
  sync->EnableProcessing();
  Status failed = db->Flush(FlushOptions());
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_OK(failed);
  EXPECT_TRUE(injected);

  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  EXPECT_EQ(value, "after");
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  EXPECT_EQ(value, "after");

  db.reset();
  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), "stable", &value));
  EXPECT_EQ(value, "after");
#endif  // NDEBUG
}



TEST(EpochNewPathTest, CompactionPlanGenerationStaleIsRejected) {
  const std::string path = TestPath("compaction_stale_plan");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 2;
  options.epoch_slab_options.non_bottom_stages = 1;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "stale-" + std::to_string(i), "v"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  std::unique_ptr<epoch::CompactionTask> task =
      engine->TEST_PlanNextTask();
  ASSERT_NE(task, nullptr);
  const auto before = engine->current_snapshot();
  ASSERT_NE(before, nullptr);
  ASSERT_EQ(task->source_record_seq, before->record_seq());

  // Release only the test reservation, then let the normal coordinator
  // consume the same oldest prefix. The original plan must be rejected by
  // the expected file-set guard rather than rebased onto the new snapshot.
  engine->TEST_Release(task->reservation);
  task->reservation = epoch::CompactionReservation();
  std::unique_ptr<epoch::CompactionTask> replacement =
      engine->TEST_PlanNextTask();
  ASSERT_NE(replacement, nullptr);
  ASSERT_OK(engine->TEST_StressExecuteTask(std::move(replacement)));
  const auto after = engine->current_snapshot();
  ASSERT_NE(after, nullptr);
  EXPECT_TRUE(engine->TEST_ValidateTask(*task, *after).IsIncomplete());
}

TEST(EpochNewPathTest, CompactionCarriesRouteRangeEvidence) {
  const std::string path = TestPath("compaction_range_evidence");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 2;
  options.epoch_slab_options.non_bottom_stages = 1;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  ASSERT_OK(db->Put(WriteOptions(), "a", "A"));
  ASSERT_OK(db->Put(WriteOptions(), "b", "B"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a",
                            "c"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "d", "D"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(10000));
  std::string value;
  EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "d", &value));
  EXPECT_EQ(value, "D");
  db.reset();
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  EXPECT_TRUE(db->Get(ReadOptions(), "a", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), "b", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), "d", &value));
  EXPECT_EQ(value, "D");
}

// Regression reproducer for the unlocked input-Version release: the reopened
// engine schedules a scatter task while DB::Open still runs
// DeleteObsoleteFiles, and destroying the task's Compaction outside the DB
// mutex let Version::~Version append to VersionSet::obsolete_files_ while the
// main thread scanned it (segfault inside VersionSet::GetObsoleteFiles).
// Pre-fix this failed intermittently in a repeated-run debug loop.
TEST(EpochNewPathTest, RecoveredFullStageWindowSchedulesScatter) {
  const std::string path = TestPath("recovered_full_stage");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  impl->epoch_engine()->StopCompactionThread();
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "recover-slot-" + std::to_string(i), "v"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  db.reset();

  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  impl = EpochImpl(db.get());
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(5000));
  EXPECT_TRUE(impl->epoch_engine()->TEST_CoordinatorIdle());
  for (int i = 0; i < 4; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "recover-slot-" + std::to_string(i),
                      &value));
    EXPECT_EQ(value, "v");
  }
}


TEST(EpochNewPathTest, IteratorSeesSortedLiveView) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("iterator"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "c", "3")); ASSERT_OK(db->Put(WriteOptions(), "a", "1"));
  ASSERT_OK(db->Put(WriteOptions(), "b", "2")); ASSERT_OK(db->Flush(FlushOptions()));
  std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions())); it->SeekToFirst();
  ASSERT_TRUE(it->Valid()); EXPECT_EQ(it->key().ToString(), "a"); it->Next();
  ASSERT_TRUE(it->Valid()); EXPECT_EQ(it->key().ToString(), "b"); it->Next();
  ASSERT_TRUE(it->Valid()); EXPECT_EQ(it->key().ToString(), "c");
}

TEST(EpochNewPathTest, SnapshotReadsOldPointAfterOverwrite) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("snapshot"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "k", "old")); ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snap = db->GetSnapshot();
  ASSERT_OK(db->Put(WriteOptions(), "k", "new")); ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; ReadOptions ro; ro.snapshot = snap; ASSERT_OK(db->Get(ro, "k", &v)); EXPECT_EQ(v, "old");
  db->ReleaseSnapshot(snap);
}

TEST(EpochNewPathTest, SnapshotReadsOldPointAcrossScatter) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("snapshot_scatter"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "snapshot-key", "old"));
  ASSERT_OK(db->Flush(FlushOptions()));
  const Snapshot* snapshot = db->GetSnapshot();
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "snapshot-key", "new-" +
                                                 std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_OK(engine->WaitForCompactionDrain(10000));
  ReadOptions ro;
  ro.snapshot = snapshot;
  std::string value;
  ASSERT_OK(db->Get(ro, "snapshot-key", &value));
  EXPECT_EQ(value, "old");
  db->ReleaseSnapshot(snapshot);
}

TEST(EpochNewPathTest, LargeDeleteRangeLeavesTailFastPath) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("range_heavy"), &db);
  for (int i = 0; i < 256; ++i) ASSERT_OK(db->Put(WriteOptions(), "k" + std::to_string(i), "v"));
  ASSERT_OK(db->Put(WriteOptions(), "zz", "tail"));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int i = 0; i < 32; ++i) ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "k" + std::to_string(i * 2), "k" + std::to_string(i * 2 + 1)));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; ASSERT_OK(db->Get(ReadOptions(), "zz", &v)); EXPECT_EQ(v, "tail");
}

TEST(EpochNewPathTest, FlushWithoutWritesIsStable) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("empty_flush"), &db);
  ASSERT_OK(db->Flush(FlushOptions())); ASSERT_OK(db->Flush(FlushOptions()));
}

TEST(EpochNewPathTest, WalRecoveryReplaysUnflushedWrite) {
  const std::string path = TestPath("wal_recovery"); std::unique_ptr<DB> db; OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "durable", "yes")); db.reset();
  Options o = EpochOptions(); o.create_if_missing = false; DB* raw = nullptr; ASSERT_OK(OpenEpochDB(o, path, &raw)); db.reset(raw);
  std::string v; ASSERT_OK(db->Get(ReadOptions(), "durable", &v)); EXPECT_EQ(v, "yes");
}

// A single unflushed WAL spans several memtables when reopened with a
// smaller buffer. Each spill has its own point files and possibly a tombstone
// file. Check both the installed view and the next MANIFEST-only recovery.
void CheckReplaySpills(bool fail_open) {
  const auto path = TestPath(fail_open ? "wal_spill_retry" : "wal_multi_spill");
  Options options = EpochOptions();
  options.write_buffer_size = 8U << 20;
  options.avoid_flush_during_shutdown = true;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const WriteOptions write;
  const ReadOptions read;
  constexpr unsigned kRows = 4096;
  auto key = [](unsigned i) { return "row-" + std::to_string(i); };
  auto payload = [](unsigned i) {
    return std::to_string(i) + std::string(144, 'a' + i % 26);
  };
  ASSERT_OK(db->Put(write, "erased", "before"));
  ASSERT_OK(db->Put(write, "deleted", "before"));
  ASSERT_OK(db->Put(write, "kept", "before"));
  for (unsigned i = 0; i < kRows; ++i) {
    if (i == kRows / 2) {
      ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), "e", "f"));
      ASSERT_OK(db->Delete(write, "deleted"));
      ASSERT_OK(db->Put(write, "kept", "after"));
    }
    ASSERT_OK(db->Put(write, key(i), payload(i)));
  }
  ASSERT_OK(db->FlushWAL(true));
  const auto* engine_before = EpochImpl(db.get())->epoch_engine();
  ASSERT_EQ(0U, engine_before->GetMetrics().flush_build_count);
  db.reset();

  options.create_if_missing = false;
  options.write_buffer_size = 128U << 10;
  if (fail_open) {
    // Fail between replay and the recovery MANIFEST commit. No pending
    // output marker may access DBImpl after the failed open destroys it.
    auto fs = std::make_shared<ManifestFaultFS>();
    auto env = NewCompositeEnv(fs);
    Options fault_options = options;
    fault_options.env = env.get();
    fs->Arm(ManifestFaultFS::Fault::kCreateWal, {});
    raw = nullptr;
    ASSERT_TRUE(OpenEpochDB(fault_options, path, &raw).IsIOError());
    ASSERT_EQ(nullptr, raw);
    ASSERT_EQ(1U, fs->failures());
  }
  for (int pass = 0; pass < 2; ++pass) {
    SCOPED_TRACE(pass);
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    if (pass == 0) {
      ASSERT_GT(engine->GetMetrics().flush_build_count, 2U);
    }
    std::string value;
    for (unsigned i = 0; i < kRows; ++i) {
      ASSERT_OK(db->Get(read, key(i), &value)) << i;
      ASSERT_EQ(payload(i), value);
    }
    EXPECT_TRUE(db->Get(read, "erased", &value).IsNotFound());
    EXPECT_TRUE(db->Get(read, "deleted", &value).IsNotFound());
    ASSERT_OK(db->Get(read, "kept", &value));
    EXPECT_EQ("after", value);
    db.reset();
  }
  ASSERT_OK(DestroyDB(path, options));
}

TEST(EpochNewPathTest, WalRecoveryPreservesEveryFlushInReplayOrder) {
  CheckReplaySpills(false);
}

TEST(EpochNewPathTest, WalRecoveryPreservesEveryFlushAcrossOpenFailure) {
  CheckReplaySpills(true);
}

TEST(EpochNewPathTest, ReopenAfterDeleteRange) {
  const std::string path = TestPath("reopen_range"); std::unique_ptr<DB> db; OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "a", "1")); ASSERT_OK(db->Put(WriteOptions(), "z", "2")); ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "a", "z")); ASSERT_OK(db->Flush(FlushOptions())); db.reset();
  Options o = EpochOptions(); o.create_if_missing = false; DB* raw = nullptr; ASSERT_OK(OpenEpochDB(o, path, &raw)); db.reset(raw);
  std::string v; EXPECT_TRUE(db->Get(ReadOptions(), "a", &v).IsNotFound()); ASSERT_OK(db->Get(ReadOptions(), "z", &v));
}

TEST(EpochNewPathTest, CrossRouteRangeEvidenceIsClippedAfterRecovery) {
  const std::string path = TestPath("cross_route_range_recovery");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  // These keys span the ordered bottom-route space.  The range excludes the
  // upper endpoint and must remain correct after Version-only recovery.
  for (const char* key : {"aa", "hm", "mz", "zz"}) {
    ASSERT_OK(db->Put(WriteOptions(), key, key));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "aa",
                            "zz"));
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();

  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  std::string value;
  for (const char* key : {"aa", "hm", "mz"}) {
    EXPECT_TRUE(db->Get(ReadOptions(), key, &value).IsNotFound()) << key;
  }
  ASSERT_OK(db->Get(ReadOptions(), "zz", &value));
  EXPECT_EQ(value, "zz");
}

TEST(EpochNewPathTest, ManyRoutesRemainReadableAfterReopen) {
  const std::string path = TestPath("many_routes"); std::unique_ptr<DB> db; OpenFresh(path, &db);
  for (int i = 0; i < 512; ++i) ASSERT_OK(db->Put(WriteOptions(), "route/" + std::to_string(i), "x"));
  ASSERT_OK(db->Flush(FlushOptions())); db.reset(); Options o = EpochOptions(); o.create_if_missing = false; DB* raw = nullptr; ASSERT_OK(OpenEpochDB(o, path, &raw)); db.reset(raw);
  for (int i : {0, 17, 255, 511}) { std::string v; ASSERT_OK(db->Get(ReadOptions(), "route/" + std::to_string(i), &v)); EXPECT_EQ(v, "x"); }
}

TEST(EpochNewPathTest, OverwriteDeleteReinsertAcrossFlushes) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("lifecycle"), &db); std::string v;
  ASSERT_OK(db->Put(WriteOptions(), "k", "1")); ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Delete(WriteOptions(), "k")); ASSERT_OK(db->Flush(FlushOptions())); EXPECT_TRUE(db->Get(ReadOptions(), "k", &v).IsNotFound());
  ASSERT_OK(db->Put(WriteOptions(), "k", "2")); ASSERT_OK(db->Flush(FlushOptions())); ASSERT_OK(db->Get(ReadOptions(), "k", &v)); EXPECT_EQ(v, "2");
}

TEST(EpochNewPathTest, PrefixRangeDoesNotDeleteOutsidePrefix) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("prefix_range"), &db);
  ASSERT_OK(db->Put(WriteOptions(), "aa", "1")); ASSERT_OK(db->Put(WriteOptions(), "ab", "2")); ASSERT_OK(db->Put(WriteOptions(), "b", "3")); ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), "aa", "b")); ASSERT_OK(db->Flush(FlushOptions()));
  std::string v; EXPECT_TRUE(db->Get(ReadOptions(), "aa", &v).IsNotFound()); EXPECT_TRUE(db->Get(ReadOptions(), "ab", &v).IsNotFound()); ASSERT_OK(db->Get(ReadOptions(), "b", &v)); EXPECT_EQ(v, "3");
}

TEST(EpochNewPathTest, LargeValuesSurviveSideBlockPath) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("large_values"), &db); std::string large(8192, 'q');
  ASSERT_OK(db->Put(WriteOptions(), "large", large)); ASSERT_OK(db->Flush(FlushOptions())); std::string got; ASSERT_OK(db->Get(ReadOptions(), "large", &got)); EXPECT_EQ(got, large);
}

TEST(EpochNewPathTest, BinaryKeysAndValuesRoundTrip) {
  std::unique_ptr<DB> db; OpenFresh(TestPath("binary"), &db); std::string k("a\0b", 3), v("x\0y", 3);
  ASSERT_OK(db->Put(WriteOptions(), k, v)); ASSERT_OK(db->Flush(FlushOptions())); std::string got; ASSERT_OK(db->Get(ReadOptions(), k, &got)); EXPECT_EQ(got, v);
}

TEST(EpochNewPathTest, ConcurrentWritersFlushCorrectly) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("concurrent"), &db);
  std::vector<std::thread> ts;
  for (int t = 0; t < 4; ++t) {
    ts.emplace_back([&db, t] {
      for (int i = 0; i < 16; ++i) {
        ASSERT_OK(db->Put(WriteOptions(),
                          "t" + std::to_string(t) + "/" + std::to_string(i),
                          "v"));
      }
    });
  }
  for (auto& t : ts) {
    t.join();
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v;
  ASSERT_OK(db->Get(ReadOptions(), "t3/15", &v));
  EXPECT_EQ(v, "v");
}

TEST(EpochNewPathTest, ConcurrentWritersAndRepeatedFlushDrain) {
  std::unique_ptr<DB> db;
  OpenFresh(TestPath("concurrent_flush_drain"), &db);
  std::atomic<bool> start{false};
  std::vector<std::thread> writers;
  for (int t = 0; t < 4; ++t) {
    writers.emplace_back([&db, &start, t] {
      while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
      for (int i = 0; i < 128; ++i) {
        ASSERT_OK(db->Put(WriteOptions(),
                          "long/" + std::to_string(t) + "/" +
                              std::to_string(i),
                          "v"));
      }
    });
  }
  start.store(true, std::memory_order_release);
  for (int i = 0; i < 16; ++i) {
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  for (auto& writer : writers) writer.join();
  ASSERT_OK(db->Flush(FlushOptions()));
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_OK(engine->WaitForCompactionDrain(15000));
  std::string value;
  for (int t : {0, 2, 3}) {
    for (int i : {0, 63, 127}) {
      ASSERT_OK(db->Get(ReadOptions(),
                        "long/" + std::to_string(t) + "/" +
                            std::to_string(i),
                        &value));
      EXPECT_EQ(value, "v");
    }
  }
}



TEST(EpochNewPathTest, ProvenClassCollisionContinuesAfterItsOwner) {
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 8;  // Keep four runs through reopen.
  options.max_open_files = -1;
  RouteReadTableOptions table;
  table.hash_keys = {{113, 127, 131, 137}};
  table.source_class_bits = 4;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  const auto path = TestPath("owner_collision_suffix");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();

  epoch::ReadHashProtocol protocol;
  protocol.cf_id = db->DefaultColumnFamily()->GetID();
  protocol.SetKeys(table.hash_keys);
  const epoch::ReadClassSpec spec{
      static_cast<uint32_t>(table.hash_keys[2] ^ table.hash_keys[3]),
      table.source_class_bits};
  const std::string target = "test-0";
  const auto id = protocol.Hash(target).identity();
  std::vector<std::string> aliases, unrelated;
  for (unsigned i = 1; i < 1024; ++i) {
    if (aliases.size() >= 2 && unrelated.size() >= 2) break;
    const auto key = "test-" + std::to_string(i);
    if (spec.ClassOf(protocol.Hash(key).identity()) == spec.ClassOf(id)) {
      aliases.push_back(key);
    } else {
      unrelated.push_back(key);
    }
  }
  ASSERT_GE(aliases.size(), 2U);
  ASSERT_GE(unrelated.size(), 2U);
  for (const auto& key : {target, aliases[0], unrelated[0], unrelated[1]}) {
    ASSERT_OK(db->Put(WriteOptions(), key, key));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto verify = [&] {
    const auto image = engine->current_snapshot()->route_state(0)->read_source;
    ASSERT_TRUE(image);
    const auto probe = image->LookupIdentity(id);
    ASSERT_EQ(epoch::ReadSourceProjection::Branch::kProven, probe.branch);
    ASSERT_EQ(4U, image->canonical_sources());
    ASSERT_EQ(2U, probe.canonical_position);
#ifndef NDEBUG
    auto* sync = SyncPoint::GetInstance();
    unsigned attempts = 0;
    sync->SetCallBack("EpochEngine::SstRead:FallbackFile",
                      [&](void*) { ++attempts; });
    sync->EnableProcessing();
#endif
    std::string v;
    const auto found = db->Get(ReadOptions(), target, &v);
    const auto absent = db->Get(ReadOptions(), aliases[1], &v);
#ifndef NDEBUG
    sync->DisableProcessing();
    sync->ClearAllCallBacks();
    // Neither collision needs to revisit the two files before the owner.
    EXPECT_EQ(2U, attempts);
#endif
    EXPECT_OK(found);
    EXPECT_TRUE(absent.IsNotFound());
    ASSERT_OK(db->Get(ReadOptions(), target, &v));
    EXPECT_EQ(target, v);
    ASSERT_OK(db->Get(ReadOptions(), aliases[0], &v));
    EXPECT_EQ(aliases[0], v);
  };
  verify();
  db.reset();
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  engine->StopCompactionThread();
  verify();

  const Snapshot* history = db->GetSnapshot();
  ASSERT_OK(db->Delete(WriteOptions(), target));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), aliases[0], "new"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string v;
  EXPECT_TRUE(db->Get(ReadOptions(), target, &v).IsNotFound());
  ReadOptions before;
  before.snapshot = history;
  ASSERT_OK(db->Get(before, target, &v));
  EXPECT_EQ(target, v);
  db->ReleaseSnapshot(history);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST(EpochNewPathTest, FoldedClassCollisionsRemainReadableAfterRecovery) {
  const std::string path = TestPath("collision_rebuild");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  const Options options = EpochOptions();
  epoch::ReadHashProtocol protocol;
  protocol.cf_id = db->DefaultColumnFamily()->GetID();
  const auto* table = options.table_factory->GetOptions<RouteReadTableOptions>();
  protocol.SetKeys(table->hash_keys);
  const epoch::ReadClassSpec spec{static_cast<uint32_t>(table->hash_keys[2] ^ table->hash_keys[3]),
                                   table->source_class_bits};
  std::map<uint32_t, std::string> seen;
  std::string first, second;
  for (uint64_t i = 0; i < 500000 && second.empty(); ++i) {
    const std::string key = "collision-key-" + std::to_string(i);
    const auto group = spec.ClassOf(protocol.Hash(key).identity());
    auto inserted = seen.emplace(group, key);
    if (!inserted.second && inserted.first->second != key) {
      first = inserted.first->second;
      second = key;
    }
  }
  ASSERT_FALSE(second.empty());
  ASSERT_OK(db->Put(WriteOptions(), first, "first"));
  ASSERT_OK(db->Put(WriteOptions(), second, "second"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_NE(first, second);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), first, &value)); EXPECT_EQ(value, "first");
  ASSERT_OK(db->Get(ReadOptions(), second, &value)); EXPECT_EQ(value, "second");
  db.reset();
  Options reopen = EpochOptions(); reopen.create_if_missing = false;
  DB* raw = nullptr; ASSERT_OK(OpenEpochDB(reopen, path, &raw)); db.reset(raw);
  ASSERT_OK(db->Get(ReadOptions(), first, &value)); EXPECT_EQ(value, "first");
  ASSERT_OK(db->Get(ReadOptions(), second, &value)); EXPECT_EQ(value, "second");
}

TEST(EpochNewPathTest, ReopenRejectsChangedEpochConfig) {
  const std::string path = TestPath("config_mismatch");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  ASSERT_OK(db->Put(WriteOptions(), "key", "value"));
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();

  Options changed = EpochOptions();
  changed.create_if_missing = false;
  ++changed.epoch_slab_options.slab_hash_seed;
  DB* raw = nullptr;
  Status s = OpenEpochDB(changed, path, &raw);
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
  delete raw;
}

// A database without an "index" CF stays fully native even when the epoch
// master switch is on: the epoch path is scoped to that CF only.
TEST(EpochNewPathTest, NativeDbWithoutIndexCfStaysNative) {
  const std::string path = TestPath("config_missing");
  Options plain;
  plain.create_if_missing = true;
  ASSERT_OK(DestroyDB(path, plain));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(plain, path, &raw));
  delete raw;

  Options epoch = EpochOptions();
  epoch.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(epoch, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  EXPECT_EQ(impl->epoch_engine(), nullptr);
  EXPECT_TRUE(impl->TEST_EpochConfigs().empty());
  ASSERT_OK(db->Put(WriteOptions(), "native", "v"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "native", &value));
  EXPECT_EQ(value, "v");
}

TEST(EpochNewPathTest, VersionOnlyRecoveryContinuesWriting) {
  const std::string path = TestPath("version_only_continue");
  std::unique_ptr<DB> db;
  OpenFresh(path, &db);
  for (int i = 0; i < 6; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "old-" + std::to_string(i), "v"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  db.reset();

  Options reopen = EpochOptions();
  reopen.create_if_missing = false;
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(reopen, path, &raw));
  db.reset(raw);
  for (int i = 0; i < 6; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "new-" + std::to_string(i), "n"));
    ASSERT_OK(db->Flush(FlushOptions()));
    std::string old_value;
    Status old_status = db->Get(ReadOptions(), "old-0", &old_value);
    ASSERT_OK(old_status) << "lost after new flush " << i;
  }
  for (const char* prefix : {"old-", "new-"}) {
    for (int i = 0; i < 6; ++i) {
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(),
                        std::string(prefix) + std::to_string(i), &value))
          << prefix << i;
    }
  }
}











TEST(EpochNewPathTest, LatestReadsUseProvenSources) {
  const std::string path = TestPath("fast_path_metrics");
  Options options = EpochOptions();
  options.epoch_slab_options.non_bottom_stages = 1;

  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  engine->StopCompactionThread();
  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "fast-" + std::to_string(i), "v"));
  }
  ASSERT_OK(db->Flush(FlushOptions()));

  epoch::SetEpochGetStatsSamplingShift(0);
  const epoch::EpochEngineMetrics before = engine->GetMetrics();
  for (int i = 0; i < 64; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), "fast-" + std::to_string(i), &value));
    ASSERT_EQ(value, "v");
  }
  for (int i = 0; i < 16; ++i) {
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), "absent-" + std::to_string(i), &value)
                    .IsNotFound());
  }
  const epoch::EpochEngineMetrics metrics = engine->GetMetrics();
  EXPECT_GT(metrics.get_source_proven - before.get_source_proven, 0U);
  EXPECT_EQ(metrics.get_authoritative_miss - before.get_authoritative_miss, 16U);
  EXPECT_EQ(metrics.get_source_ordered_fallback - before.get_source_ordered_fallback, 0U);
  epoch::SetEpochGetStatsSamplingShift(10);
}

// GaussDB transaction point reads (TxnGet / TxnGetForUpdate -> GaussdbTxn::Get
// -> WriteBatchWithIndex::GetFromBatchAndDB) always carry a ReadCallback for
// unprepared/rolled-back/CSN visibility. The route fast path must serve them:
// GetContext applies the callback per record and skips hidden versions to the
// older one, and the source/route-local probes stay in charge. This test hides
// the newest version's sequence behind a synthetic callback and requires the
// fast-path counters to move while the older value is returned.
TEST(EpochNewPathTest, CallbackReadsUseNewReader) {
  const std::string path = TestPath("callback_fast_path");
  Options options = EpochOptions();
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = EpochCfDescs(options);
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  auto* engine = impl->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  engine->StopCompactionThread();

  const Slice key("callback-key");
  ASSERT_OK(db->Put(WriteOptions(), handles[1], key, "v1"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  const SequenceNumber v1_seq = impl->GetLastPublishedSequence();
  ASSERT_OK(db->Put(WriteOptions(), handles[1], key, "v2"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  const SequenceNumber v2_seq = impl->GetLastPublishedSequence();
  ASSERT_GT(v2_seq, v1_seq);

  auto fast_path_delta = [](const epoch::EpochEngineMetrics& a,
                            const epoch::EpochEngineMetrics& b) {
    return (a.get_source_proven - b.get_source_proven) +
           (a.get_authoritative_miss - b.get_authoritative_miss) +
           (a.get_bottom_sst_probes - b.get_bottom_sst_probes) +
           (a.get_fallback_sst_probes - b.get_fallback_sst_probes);
  };

  epoch::SetEpochGetStatsSamplingShift(0);
  HidingReadCallback cb(v1_seq + 1, v2_seq);
  ReadOptions ro;
  {
    const epoch::EpochEngineMetrics before = engine->GetMetrics();
    PinnableSlice value;
    DBImpl::GetImplOptions get_options;
    get_options.column_family = handles[1];
    get_options.value = &value;
    get_options.callback = &cb;
    const Status s = impl->GetImpl(ro, key, get_options);
    ASSERT_OK(s) << s.ToString();
    EXPECT_EQ(value.ToString(), "v1");
    EXPECT_GT(fast_path_delta(engine->GetMetrics(), before), 0U)
        << "callback Get must use the new route source path";
  }
  {
    // The transaction MultiGet funnel (TxnMultiGet) must stay on the fast path
    // as well.
    const epoch::EpochEngineMetrics before = engine->GetMetrics();
    PinnableSlice mg_value;
    Status mg_status;
    KeyContext key_context(handles[1], key, &mg_value, nullptr, nullptr,
                           &mg_status);
    autovector<KeyContext*, MultiGetContext::MAX_BATCH_SIZE> sorted_keys;
    sorted_keys.push_back(&key_context);
    impl->MultiGetWithCallback(ro, handles[1], &cb, &sorted_keys);
    ASSERT_OK(mg_status) << mg_status.ToString();
    EXPECT_EQ(mg_value.ToString(), "v1");
    EXPECT_GT(fast_path_delta(engine->GetMetrics(), before), 0U)
        << "callback MultiGet must use the new route source path";
  }
  // Without the callback the newest version is visible again: the hidden
  // sequence only exists in the synthetic filter.
  {
    std::string value;
    ASSERT_OK(db->Get(ro, handles[1], key, &value));
    EXPECT_EQ(value, "v2");
  }
  epoch::SetEpochGetStatsSamplingShift(10);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// Parallel leaf execution (docs 7.5.8): one ordered-prefix task expands into
// one independent job per final leaf; the dedicated pool runs them
// concurrently and the task finalizes only after all of them finished.
TEST(EpochNewPathTest, ParallelLeafJobsSplitMultiLeafScatter) {
  const std::string path = TestPath("parallel_leaf_jobs");
  Options options = EpochOptions();
  options.max_background_jobs = 8;
  options.max_background_compactions = 8;
  options.max_background_flushes = 4;
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  std::map<std::string, std::string> expected;
  for (int batch = 0; batch < 12; ++batch) {
    for (int i = 0; i < 64; ++i) {
      std::string key(1, static_cast<char>((i % 4) * 64 + 1));
      key += "par-" + std::to_string(batch * 64 + i);
      const std::string value = "v" + std::to_string(batch * 64 + i);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  const epoch::EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.scatter_job_count, 0U);
  // Every scatter task has exactly fanout final leaves; every sink task has
  // exactly one. The leaf-job count proves the task was decomposed and run by
  // the dedicated pool instead of one whole-task worker.
  EXPECT_EQ(m.leaf_job_count,
            4 * m.scatter_job_count + m.sink_job_count);
  EXPECT_GE(m.leaf_job_peak_in_flight, 2U);
  EXPECT_GT(m.leaf_job_open_count, 0U);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    ASSERT_EQ(value, entry.second);
  }
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    ASSERT_EQ(value, entry.second);
  }
}

// The leaf-span scaling knob groups adjacent leaves into one job; the group
// still streams through one range-clipped iterator and one builder per leaf.
TEST(EpochNewPathTest, LeafGroupJobsAmortizeOpens) {
  const std::string path = TestPath("leaf_group_jobs");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  options.epoch_slab_options.epoch_compaction_leaf_group = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  std::map<std::string, std::string> expected;
  for (int batch = 0; batch < 8; ++batch) {
    for (int i = 0; i < 64; ++i) {
      std::string key(1, static_cast<char>((i % 4) * 64 + 1));
      key += "grp-" + std::to_string(batch * 64 + i);
      const std::string value = "g" + std::to_string(batch * 64 + i);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  const epoch::EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.scatter_job_count, 0U);
  // 4 leaves / group 2 => exactly two leaf jobs per scatter task.
  EXPECT_EQ(m.leaf_job_count,
            2 * m.scatter_job_count + m.sink_job_count);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    ASSERT_EQ(value, entry.second);
  }
}

// Hash routing has no usable key ranges, so the executor must fall back to
// the single whole-task merge stream (one job per task) and stay correct.
TEST(EpochNewPathTest, HashRoutingFallsBackToSinglePass) {
  const std::string path = TestPath("hash_fallback");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.path_assignment_mode =
      PathAssignmentMode::kHash;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  std::map<std::string, std::string> expected;
  for (int batch = 0; batch < 8; ++batch) {
    for (int i = 0; i < 64; ++i) {
      const std::string key = "hash-" + std::to_string(batch * 64 + i);
      const std::string value = "h" + std::to_string(batch * 64 + i);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  const epoch::EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.scatter_job_count, 0U);
  // Hash mode never expands into leaf jobs: one job per task.
  EXPECT_EQ(m.leaf_job_count, m.scatter_job_count + m.sink_job_count);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    ASSERT_EQ(value, entry.second);
  }
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    ASSERT_EQ(value, entry.second);
  }
}

// ---- custom route sharder (docs 7.5.9) ----

// GaussDB index keys: [db_id fixed32][table_id fixed32][payload]. The router
// key is the leading metadata prefix; the comparator orders those bytes.
class IndexTupleLikeComparator final : public Comparator {
 public:
  static const Comparator* Get() {
    static IndexTupleLikeComparator comparator;
    return &comparator;
  }

  // Counts comparisons with an operand that is not a well-formed packed index
  // tuple (the 8-byte meta prefix). Epoch must never hand synthetic route
  // boundaries to the CF comparator; this counter makes the violation
  // observable without aborting the test process the way GaussDB's
  // IndexMetaBinpacker assertion does.
  static std::atomic<uint64_t>& Violations() {
    static std::atomic<uint64_t> violations{0};
    return violations;
  }
  static void ResetViolations() {
    Violations().store(0, std::memory_order_relaxed);
  }

  bool CanKeysWithDifferentByteContentsBeEqual() const override { return false; }

  const char* Name() const override {
    return "obs.test.IndexTupleLikeComparator.v1";
  }

  int Compare(const Slice& lhs, const Slice& rhs) const override {
    constexpr size_t kMetaSize = 8;
    if (lhs.size() < kMetaSize || rhs.size() < kMetaSize) {
      Violations().fetch_add(1, std::memory_order_relaxed);
    }
    if (lhs.size() >= kMetaSize && rhs.size() >= kMetaSize) {
      const int meta = std::memcmp(lhs.data(), rhs.data(), kMetaSize);
      if (meta != 0) return meta < 0 ? -1 : 1;
      if (lhs.size() >= kMetaSize + 4 && rhs.size() >= kMetaSize + 4) {
        const uint32_t la = DecodeFixed32(lhs.data() + kMetaSize);
        const uint32_t ra = DecodeFixed32(rhs.data() + kMetaSize);
        if (la != ra) return la < ra ? -1 : 1;
      }
    }
    return BytewiseComparator()->Compare(lhs, rhs);
  }

  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

std::string GaussdbIndexKey(uint32_t db_id, uint32_t table_id,
                            const std::string& payload) {
  std::string key;
  PutFixed32(&key, db_id);
  PutFixed32(&key, table_id);
  key.append(payload);
  return key;
}

// Force all user keys into one bucket. Keep the comparator and arena alive
// for the lifetime of the representation and its iterators.
struct HashHistory {
  using Cursor = std::unique_ptr<MemTableRep::Iterator>;
  using Rows = std::vector<const char*>;

  MemTable::KeyComparator cmp{InternalKeyComparator(BytewiseComparator())};
  Arena arena;
  std::unique_ptr<MemTableRep> rep;

  explicit HashHistory(size_t buckets = 1)
      : rep(NewVersionedHashMemTableFactory(buckets)->CreateMemTableRep(
            cmp, &arena, nullptr, nullptr)) {}

  const char* Add(const Slice& key, SequenceNumber n,
                  ValueType type = kTypeValue) {
    InternalKey internal(key, n, type);
    std::string encoded;
    PutLengthPrefixedSlice(&encoded, internal.Encode());
    PutLengthPrefixedSlice(&encoded, type == kTypeDeletion ? "" : "v");
    char* data;
    auto handle = rep->Allocate(encoded.size(), &data);
    std::memcpy(data, encoded.data(), encoded.size());
    rep->Insert(handle);
    return data;
  }

  Rows Visible(const Slice& key, SequenceNumber n) {
    LookupKey query(key, n);
    Rows result;
    rep->Get(query, &result, [](void* dest, const char* row) {
      static_cast<Rows*>(dest)->push_back(row);
      return true;
    });
    return result;
  }

  Cursor NewCursor() { return Cursor(rep->GetIterator()); }

  static Rows Forward(const Cursor& it) {
    Rows result;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      result.push_back(it->key());
    }
    return result;
  }
};

TEST(EpochNewPathTest, VersionedHashOrderAtPartitionBoundaries) {
  // Exercise both sides of the partition threshold, wide scatter cycles,
  // complete prefix ties and partial groups of nonempty buckets.
  for (size_t n : {0, 1, 15, 16, 17, 2047, 2048, 2049, 24577, 49153, 98305}) {
    SCOPED_TRACE(n);
    HashHistory h(131072);
    HashHistory::Rows expected;
    for (size_t i = 0; i < n; ++i) {
      // Randomize the leading bits for large inputs. In the other cases
      // some keys agree for two words, so the tie breaker matters.
      std::string k(n == 2048 ? 16 : n <= 2049 ? 8 : 0, '\0');
      const uint32_t tag = n <= 2049 ? static_cast<uint32_t>(i % 5)
                               : static_cast<uint32_t>(i * 2654435761U);
      PutFixed32(&k, tag);
      k += std::to_string(i);
      expected.push_back(h.Add(k, 8));
      if (i % 7 == 0) {
        expected.push_back(h.Add(k, 3, kTypeDeletion));
        expected.push_back(h.Add(k, 6));
      }
    }
    h.rep->MarkReadOnly();
    std::sort(expected.begin(), expected.end(), [&](const char* a,
                                                    const char* b) {
      return h.cmp(a, b) < 0;
    });
    auto it = h.NewCursor();
    ASSERT_EQ(HashHistory::Forward(it), expected);
    if (expected.empty()) continue;
    // Switch from forward traversal to seek and reverse traversal.
    it->SeekToFirst();
    const size_t middle = expected.size() / 2;
    const char* key = expected[middle];
    it->Seek(GetLengthPrefixedSlice(key), key);
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->key(), key);
    for (size_t j = middle; j > 0; --j) {
      it->Prev();
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(it->key(), expected[j - 1]);
    }
    it->Prev();
    ASSERT_FALSE(it->Valid());
    ASSERT_EQ(HashHistory::Forward(it), expected);
  }
}

TEST(EpochNewPathTest, VersionedHashLookupSurvivesHeadReplacement) {
  HashHistory h;
  const std::string a("a\0", 2);
  const std::string long_key(180, 'a');
  auto first = h.Add(a, 2);
  auto middle = h.Add(long_key, 4);
  auto last = h.Add("a", 3);
  auto newest = h.Add(long_key, 18);
  auto newer = h.Add(a, 15);
  auto between = h.Add(long_key, 7);
  auto old = h.Add(long_key, 1);
  auto tombstone = h.Add(long_key, 7, kTypeDeletion);
  using Rows = HashHistory::Rows;
  for (int pass = 0; pass < 2; ++pass) {
    if (pass) h.rep->MarkReadOnly();
    EXPECT_EQ((Rows{newer, first}), h.Visible(a, 15));
    EXPECT_EQ((Rows{last}), h.Visible("a", 15));
    EXPECT_EQ((Rows{newest, tombstone, between, middle, old}),
              h.Visible(long_key, 18));
    EXPECT_EQ((Rows{tombstone, between, middle, old}), h.Visible(long_key, 7));
    EXPECT_EQ((Rows{middle, old}), h.Visible(long_key, 6));
    EXPECT_TRUE(h.Visible(long_key, 0).empty());
    EXPECT_TRUE(h.Visible("other", 42).empty());
    EXPECT_TRUE(h.rep->Contains(between));
    EXPECT_TRUE(h.rep->Contains(tombstone));
  }
}

TEST(EpochNewPathTest, VersionedHashFrozenCursorPreservesTiedPosition) {
  HashHistory h;
  auto b = h.Add("b", 5);
  auto c = h.Add("c", 4);
  auto a = h.Add("a", 3);
  // The internal memtable comparator does not break a sequence tie by type.
  auto del = h.Add("b", 5, kTypeDeletion);
  h.rep->MarkReadOnly();
  auto it = h.NewCursor();
  EXPECT_FALSE(it->Valid());
  it->SeekToFirst();
  it->Next();
  it->Next();
  ASSERT_TRUE(it->Valid());
  ASSERT_EQ(b, it->key());
  it->Prev();
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(del, it->key());
  it->Prev();
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(a, it->key());
  it->Prev();
  EXPECT_FALSE(it->Valid());
  auto seek = h.NewCursor();
  seek->Seek(GetLengthPrefixedSlice(b), b);
  ASSERT_TRUE(seek->Valid());
  EXPECT_EQ(del, seek->key());
  auto before = h.NewCursor();
  before->SeekForPrev(InternalKey("bb", 1, kTypeValue).Encode(), nullptr);
  ASSERT_TRUE(before->Valid());
  EXPECT_EQ(b, before->key());
  auto reverse = h.NewCursor();
  reverse->SeekToLast();
  ASSERT_TRUE(reverse->Valid());
  EXPECT_EQ(c, reverse->key());
  EXPECT_EQ((HashHistory::Rows{a, del, b, c}), h.Forward(it));
}

TEST(EpochNewPathTest, VersionedHashMutableCursorRetainsCapturedRows) {
  HashHistory h;
  auto empty = h.NewCursor();
  auto first = h.Add("k", 2);
  auto last = h.Add("k", 8);
  auto captured = h.NewCursor();
  auto between = h.Add("k", 4);
  auto head = h.Add("k", 9);
  auto other = h.Add("z", 3);
  h.rep->MarkReadOnly();
  EXPECT_TRUE(h.Forward(empty).empty());
  EXPECT_EQ((HashHistory::Rows{last, first}), h.Forward(captured));
  auto frozen = h.NewCursor();
  const HashHistory::Rows expected{head, last, between, first, other};
  EXPECT_EQ(expected, h.Forward(frozen));
  EXPECT_EQ(expected, h.Forward(frozen));
  frozen->SeekForPrev(InternalKey("a", 1, kTypeValue).Encode(), nullptr);
  EXPECT_FALSE(frozen->Valid());
  frozen->SeekForPrev(InternalKey("zz", 1, kTypeValue).Encode(), nullptr);
  ASSERT_TRUE(frozen->Valid());
  EXPECT_EQ(other, frozen->key());
}

TEST(EpochNewPathTest, VersionedHashFactoryRejectsIncompatibleOptions) {
  Options options = EpochOptions();
  options.allow_concurrent_memtable_write = false;
  for (size_t n : {0u, 3u, 4096u, 1u << 27}) {
    auto invalid = NewVersionedHashMemTableFactory(n);
    ASSERT_TRUE(invalid->ValidateOptions(options, options).IsInvalidArgument());
  }
  auto factory = NewVersionedHashMemTableFactory(128);
  ASSERT_OK(factory->ValidateOptions(options, options));
  for (int i = 0; i < 4; ++i) {
    Options bad = options;
    bad.memtable_factory = factory;
    if (i == 0) bad.comparator = ReverseBytewiseComparator();
    if (i == 1) bad.allow_concurrent_memtable_write = true;
    if (i == 2) bad.unordered_write = true;
    if (i == 3) bad.inplace_update_support = true;
    ASSERT_TRUE(factory->ValidateOptions(bad, bad).IsInvalidArgument());
    DB* raw = nullptr;
    Status s = OpenEpochDB(bad, TestPath("bad_hash"), &raw);
    std::unique_ptr<DB> db(raw);
    EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
  }
}

TEST(EpochNewPathTest, VersionedHashFlushPreservesHistories) {
  Options opts = EpochOptions();
  opts.allow_concurrent_memtable_write = false;
  opts.write_buffer_size = 2U << 20;
  opts.epoch_slab_options.target_file_size = 128U << 10;
  opts.memtable_factory = NewVersionedHashMemTableFactory(512);
  const std::string path = TestPath("versioned_hash");
  ASSERT_OK(DestroyDB(path, opts));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(opts, path, &raw));
  std::unique_ptr<DB> db(raw);
  const WriteOptions w;
  const std::string prefix("scope\0k/", 8);
  auto key = [&](size_t i) { return prefix + char(i >> 8) + char(i & 255); };
  using Values = std::map<std::string, std::string>;
  Values first;
  // Include keys with the same padded first and second words. The
  // comparison inside a bin must resolve them in full bytewise order.
  for (auto& k : {prefix, prefix + std::string(1, '\0'),
                  prefix + std::string(180, 'z')}) {
    first[k] = "boundary";
    ASSERT_OK(db->Put(w, k, first[k]));
  }
  for (size_t i = 0; i < 4096; ++i) {
    const auto k = key((i * 173) % 4096);
    first[k] = "v" + std::to_string(i);
    ASSERT_OK(db->Put(w, k, first[k]));
  }
  ReadOptions before;
  before.snapshot = db->GetSnapshot();
  Values next = first;
  for (size_t i = 0; i < 4096; i += 3) {
    const auto k = key(i);
    ASSERT_OK(db->Delete(w, k));
    next.erase(k);
    if (i % 2 == 0) {
      next[k] = "live" + std::to_string(i);
      ASSERT_OK(db->Put(w, k, next[k]));
    }
  }
  ASSERT_OK(
      db->DeleteRange(w, db->DefaultColumnFamily(), key(1024), key(2048)));
  next.erase(next.lower_bound(key(1024)), next.lower_bound(key(2048)));
  ASSERT_OK(db->Put(w, key(1500), "revived"));
  next[key(1500)] = "revived";
  auto verify = [&](const ReadOptions& ro, const Values& expected) {
    std::string v;
    for (const auto& k :
         {prefix, key(0), key(3), key(1024), key(1500), key(2048), key(4095)}) {
      auto s = db->Get(ro, k, &v);
      auto p = expected.find(k);
      if (p == expected.end()) {
        ASSERT_TRUE(s.IsNotFound()) << s.ToString();
      } else {
        ASSERT_OK(s);
        ASSERT_EQ(p->second, v);
      }
    }
    std::unique_ptr<Iterator> it(db->NewIterator(ro));
    it->SeekToFirst();
    for (const auto& p : expected) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(it->key().ToString(), p.first);
      ASSERT_EQ(it->value().ToString(), p.second);
      it->Next();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it->SeekToLast();
    for (auto p = expected.rbegin(); p != expected.rend(); ++p) {
      ASSERT_TRUE(it->Valid());
      ASSERT_EQ(it->key().ToString(), p->first);
      ASSERT_EQ(it->value().ToString(), p->second);
      it->Prev();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it->SeekForPrev(key(1499));
    ASSERT_TRUE(it->Valid());
    ASSERT_EQ(it->key().ToString(),
              std::prev(expected.upper_bound(key(1499)))->first);
    ASSERT_OK(it->status());
  };
  verify(before, first);
  verify(ReadOptions(), next);
  ASSERT_OK(db->Flush(FlushOptions()));
  verify(before, first);
  verify(ReadOptions(), next);
  db->ReleaseSnapshot(before.snapshot);
  before.snapshot = nullptr;
  ASSERT_OK(db->Put(w, key(1300), "after flush"));
  next[key(1300)] = "after flush";
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(EpochImpl(db.get())->epoch_engine()->WaitForCompactionDrain(15000));
  verify(ReadOptions(), next);
  db.reset();
  // The same files can be opened with the standard skip list.
  opts.memtable_factory = std::make_shared<SkipListFactory>();
  ASSERT_OK(OpenEpochDB(opts, path, &raw));
  db.reset(raw);
  verify(ReadOptions(), next);
  db.reset();
  ASSERT_OK(DestroyDB(path, opts));
}

TEST(EpochNewPathTest, OrderedBoundariesMatchPhysicalRangesAndReopen) {
  Options options = EpochOptions();
  auto& layout = options.epoch_slab_options;
  layout.fanout = 2;
  layout.non_bottom_stages = 3;
  layout.ordered_prefix_bytes = 0;
  layout.path_assignment_mode = PathAssignmentMode::kOrderedPrefix;
  const std::string prefix = "shared-prefix:";
  const std::vector<std::string> splits{
      prefix + "b", prefix + "b" + std::string(1, '\0'), prefix + "d"};
  ASSERT_OK(NewOrderedBoundaryRouter(splits, &layout.route_router));
  epoch::PartitionMap map;
  ASSERT_OK(epoch::PartitionMap::Create(layout, &map));
  EXPECT_EQ(4U, map.BottomRangeCount());
  EXPECT_EQ(splits[1], map.StageRange(1, 0).largest_exclusive);
  EXPECT_EQ(splits[1], map.StageRange(1, 1).smallest);
  uint64_t route = 0;
  EXPECT_FALSE(map.SingleRouteRange(splits[0], splits[2], &route));
  const std::vector<std::string> keys{
      "a", prefix + "a", splits[0], splits[1], prefix + "c", splits[2], "z"};
  const unsigned routes[]{0, 0, 1, 2, 2, 3, 3};
  std::string encoded;
  map.Encode(&encoded);
  epoch::PartitionMap decoded;
  ASSERT_OK(epoch::PartitionMap::Decode(encoded, &decoded));
  for (size_t i = 0; i < keys.size(); ++i) {
    EXPECT_EQ(routes[i], map.AssignBottom(keys[i]));
    EXPECT_EQ(routes[i], decoded.AssignBottom(keys[i]));
    const auto& range = map.BottomRange(routes[i]);
    if (range.has_smallest) {
      EXPECT_LE(range.smallest, keys[i]);
    }
    if (range.has_largest) {
      EXPECT_LT(keys[i], range.largest_exclusive);
    }
  }
  std::string roundtrip;
  decoded.Encode(&roundtrip);
  EXPECT_EQ(encoded, roundtrip);
  encoded.back() ^= 1;
  EXPECT_TRUE(epoch::PartitionMap::Decode(encoded, &decoded).IsCorruption());

  const std::string path = TestPath("ordered_boundaries");
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  const WriteOptions write;
  for (int j = 0; j < 12; ++j) {
    for (const auto& key : keys) {
      ASSERT_OK(db->Put(write, key, std::to_string(j) + key));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_OK(engine->WaitForCompactionDrain(15000));
  ReadOptions old;
  old.snapshot = db->GetSnapshot();
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), splits[0],
                            splits[2]));
  ASSERT_OK(db->Put(write, splits[1], "new"));
  const auto check = [&](const ReadOptions& read, bool historical) {
    std::vector<std::string> visible;
    for (size_t i = 0; i < keys.size(); ++i) {
      std::string value;
      Status s = db->Get(read, keys[i], &value);
      if (!historical && (i == 2 || i == 4)) {
        EXPECT_TRUE(s.IsNotFound()) << s.ToString();
        continue;
      }
      EXPECT_OK(s);
      EXPECT_EQ(!historical && i == 3 ? "new" : "11" + keys[i], value);
      visible.push_back(keys[i]);
    }
    std::unique_ptr<Iterator> it(db->NewIterator(read));
    it->SeekToFirst();
    for (const auto& key : visible) {
      ASSERT_TRUE(it->Valid());
      EXPECT_EQ(key, it->key().ToString());
      it->Next();
    }
    EXPECT_FALSE(it->Valid());
    EXPECT_OK(it->status());
    it->SeekToLast();
    for (auto i = visible.rbegin(); i != visible.rend(); ++i) {
      ASSERT_TRUE(it->Valid());
      EXPECT_EQ(*i, it->key().ToString());
      it->Prev();
    }
    EXPECT_FALSE(it->Valid());
    EXPECT_OK(it->status());
  };
  check(old, true);
  check(ReadOptions(), false);
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(15000));
  check(old, true);
  check(ReadOptions(), false);
  db->ReleaseSnapshot(old.snapshot);
  db.reset();
  raw = nullptr;
  options.create_if_missing = false;
  ASSERT_OK(NewOrderedBoundaryRouter(splits, &layout.route_router));
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  check(ReadOptions(), false);
  db.reset();
  raw = nullptr;
  auto other = splits;
  other.back() += "x";
  ASSERT_OK(NewOrderedBoundaryRouter(other, &layout.route_router));
  ASSERT_NOK(OpenEpochDB(options, path, &raw));
  layout.route_router = NewGaussdbRouteRouter();
  ASSERT_NOK(OpenEpochDB(options, path, &raw));
}

TEST(EpochNewPathTest, OrderedBoundariesValidateInputsAndOrdinalKeys) {
  auto opts = EpochOptions().epoch_slab_options;
  opts.fanout = 4;
  opts.non_bottom_stages = 2;
  opts.path_assignment_mode = PathAssignmentMode::kOrderedPrefix;
  opts.ordered_prefix_bytes = 0;
  auto& router = opts.route_router;
  EXPECT_NOK(NewOrderedBoundaryRouter({"a", "a", "b"}, &router));
  EXPECT_NOK(NewOrderedBoundaryRouter({"a", "c", "b"}, &router));
  EXPECT_NOK(NewOrderedBoundaryRouter({"", "a", "b"}, &router));
  EXPECT_NOK(NewOrderedBoundaryRouter({"a", "b", "c"}, nullptr));
  epoch::PartitionMap map;
  ASSERT_OK(NewOrderedBoundaryRouter({"a", "b"}, &router));
  EXPECT_NOK(epoch::PartitionMap::Create(opts, &map));
  ASSERT_OK(NewOrderedBoundaryRouter({"a", "b", "c", "d"}, &router));
  EXPECT_NOK(epoch::PartitionMap::Create(opts, &map));
  ASSERT_OK(NewOrderedBoundaryRouter({"\1", "\2", "\3"}, &router));
  ASSERT_OK(epoch::PartitionMap::Create(opts, &map));
  epoch::PathAllocator allocator(&map);
  EXPECT_NOK(allocator.ValidateComparator(*ReverseBytewiseComparator()));
  EXPECT_OK(allocator.ValidateComparator(*BytewiseComparator()));
  std::string wire;
  map.Encode(&wire);
  epoch::PartitionMap decoded;
  ASSERT_OK(epoch::PartitionMap::Decode(wire, &decoded));
  for (int i = 0; i < 256; ++i) {
    const std::string key(1, static_cast<char>(i));
    EXPECT_EQ(std::min(i, 3), static_cast<int>(map.AssignBottom(key)));
    EXPECT_EQ(map.AssignBottom(key), decoded.AssignBottom(key));
  }
  opts.ordered_prefix_bytes = 1;
  EXPECT_NOK(epoch::PartitionMap::Create(opts, &map));
  opts.ordered_prefix_bytes = 0;
  opts.path_assignment_mode = PathAssignmentMode::kHash;
  EXPECT_NOK(epoch::PartitionMap::Create(opts, &map));
}

TEST(EpochNewPathTest, MissingPointCountedOnceAcrossBottomBounds) {
  Options opts = EpochOptions();
  opts.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  opts.epoch_slab_options.fanout = 2;
  const std::string path = TestPath("count_bottom_misses");
  ASSERT_OK(DestroyDB(path, opts));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(opts, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  const auto key = [](char c) {
    return GaussdbIndexKey(1, 5, std::string(1, c));
  };
  for (int j = 0; j < 4; ++j) {
    ASSERT_OK(db->Put(WriteOptions(), key('b'), "left"));
    ASSERT_OK(db->Put(WriteOptions(), key('d'), "right"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  ASSERT_EQ(1U, engine->current_snapshot()->BottomFiles(0).size());
  struct SamplingGuard {
    SamplingGuard() { epoch::SetEpochGetStatsSamplingShift(0); }
    ~SamplingGuard() { epoch::SetEpochGetStatsSamplingShift(10); }
  } guard;
  std::string value;
  for (char c : {'a', 'c', 'e'}) {
    const auto before = engine->GetMetrics();
    ASSERT_TRUE(db->Get(ReadOptions(), key(c), &value).IsNotFound());
    const auto after = engine->GetMetrics();
    EXPECT_EQ(1U, after.get_authoritative_miss - before.get_authoritative_miss);
    EXPECT_EQ(c == 'c' ? 1U : 0U,
              after.get_bottom_sst_probes - before.get_bottom_sst_probes);
  }

  // A repeated path should sample both its probe and its final result.
  epoch::SetEpochGetStatsSamplingShift(4);
  const auto before = engine->GetMetrics();
  for (int i = 0; i < 4096; ++i) {
    ASSERT_TRUE(db->Get(ReadOptions(), key('c'), &value).IsNotFound());
  }
  const auto after = engine->GetMetrics();
  for (auto n : {after.get_authoritative_miss - before.get_authoritative_miss,
                 after.get_bottom_sst_probes - before.get_bottom_sst_probes}) {
    EXPECT_GE(n, 3900U);
    EXPECT_LE(n, 4300U);
  }
}

TEST(EpochNewPathTest, UnboundedScanPreservesOverlappingVersionsAndSeeks) {
  Options opts = EpochOptions();
  opts.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  opts.epoch_slab_options.fanout = 2;
  opts.write_buffer_size = 1 << 20;
  opts.target_file_size_base = 16 << 10;
  opts.epoch_slab_options.target_file_size = opts.target_file_size_base;
  const std::string path = TestPath("grouped_scan");
  ASSERT_OK(DestroyDB(path, opts));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(opts, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  const WriteOptions write;
  const auto key = [](int i) {
    return GaussdbIndexKey(1, 5, std::to_string(10000 + i));
  };

  // First build disjoint bottom files. A new file then overlaps them,
  // including the extrema of the original key space.
  for (int j = 0; j < 4; ++j) {
    for (int i = 0; i < 512; ++i) {
      ASSERT_OK(db->Put(write, key(i), std::string(200, 'a' + j)));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  ASSERT_GE(engine->current_snapshot()->BottomFiles(0).size(), 2U);
  const auto* snap = db->GetSnapshot();
  ASSERT_NE(snap, nullptr);
  for (int i = 0; i < 512; ++i) {
    if (i % 7 == 0) {
      ASSERT_OK(db->Delete(write, key(i)));
    } else if (i % 3 == 0) {
      ASSERT_OK(db->Put(write, key(i), "new"));
    }
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), key(79),
                            key(361)));
  ASSERT_OK(db->Put(write, key(151), "later"));

  auto verify = [&](bool historical, bool ignore, bool expect_grouped) {
    ReadOptions ro;
    ro.snapshot = historical ? snap : nullptr;
    ro.ignore_range_deletions = ignore;
    ReadOptions eager = ro;
    eager.table_filter = [](const TableProperties&) { return true; };
#ifndef NDEBUG
    auto* sync = SyncPoint::GetInstance();
    int plans = 0;
    sync->SetCallBack("DBImpl::NewInternalIterator:EpochScanGroups",
                      [&](void*) { ++plans; });
    sync->EnableProcessing();
#else
    (void)expect_grouped;
#endif
    std::unique_ptr<Iterator> it(db->NewIterator(ro));
    std::unique_ptr<Iterator> reference(db->NewIterator(eager));
#ifndef NDEBUG
    sync->DisableProcessing();
    sync->ClearAllCallBacks();
    EXPECT_EQ(expect_grouped ? 1 : 0, plans);
#endif
    auto compare = [&](int i) {
      for (Iterator* cursor : {it.get(), reference.get()}) {
        ASSERT_OK(cursor->status());
        ASSERT_TRUE(cursor->Valid()) << i;
        ASSERT_EQ(key(i), cursor->key().ToString());
        const std::string value =
            !historical && i == 151 ? "later" :
            !historical && i % 3 == 0 ? "new" : std::string(200, 'd');
        ASSERT_EQ(value, cursor->value().ToString()) << i;
      }
    };
    std::vector<int> rows;
    for (int i = 0; i < 512; ++i) {
      if (historical || i == 151 ||
          (i % 7 != 0 && (ignore || i < 79 || i >= 361))) {
        rows.push_back(i);
      }
    }
    it->SeekToFirst();
    reference->SeekToFirst();
    for (int i : rows) {
      ASSERT_NO_FATAL_FAILURE(compare(i));
      it->Next();
      reference->Next();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_FALSE(reference->Valid());
    ASSERT_OK(it->status());
    ASSERT_OK(reference->status());

    it->SeekToLast();
    reference->SeekToLast();
    for (auto p = rows.rbegin(); p != rows.rend(); ++p) {
      ASSERT_NO_FATAL_FAILURE(compare(*p));
      it->Prev();
      reference->Prev();
    }
    ASSERT_FALSE(it->Valid());
    ASSERT_FALSE(reference->Valid());
    ASSERT_OK(it->status());
    ASSERT_OK(reference->status());

    for (int i : {0, 63, 79, 105, 150, 151, 152, 360, 361, 400, 511, 512}) {
      const auto next = std::lower_bound(rows.begin(), rows.end(), i);
      it->Seek(key(i));
      reference->Seek(key(i));
      if (next == rows.end()) {
        EXPECT_FALSE(it->Valid());
        EXPECT_FALSE(reference->Valid());
      } else {
        ASSERT_NO_FATAL_FAILURE(compare(*next));
        if (next != rows.begin()) {
          it->Prev();
          reference->Prev();
          ASSERT_NO_FATAL_FAILURE(compare(*(next - 1)));
          it->Next();
          reference->Next();
          ASSERT_NO_FATAL_FAILURE(compare(*next));
        }
      }
      const auto prev = std::upper_bound(rows.begin(), rows.end(), i);
      it->SeekForPrev(key(i));
      reference->SeekForPrev(key(i));
      if (prev == rows.begin()) {
        EXPECT_FALSE(it->Valid());
        EXPECT_FALSE(reference->Valid());
      } else {
        ASSERT_NO_FATAL_FAILURE(compare(*(prev - 1)));
      }
      ASSERT_OK(it->status());
      ASSERT_OK(reference->status());
    }
  };
  verify(true, false, true);
  verify(false, false, true);
  verify(false, true, true);
  db->ReleaseSnapshot(snap);
  // Flushing the range places it in the separate SST lane. That layout
  // still uses the eager plan and the outer range visibility wrapper.
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  verify(false, false, false);
}

TEST(EpochNewPathTest, LazyBottomKeepsMemtableRangeSlot) {
  Options opts = EpochOptions();
  opts.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  opts.epoch_slab_options.fanout = 2;
  opts.write_buffer_size = 1 << 20;
  opts.target_file_size_base = 16 << 10;
  opts.epoch_slab_options.target_file_size = opts.target_file_size_base;
  const std::string path = TestPath("lazy_bottom_range_slot");
  ASSERT_OK(DestroyDB(path, opts));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(opts, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  const WriteOptions write;
  const auto key = [](int i) {
    return GaussdbIndexKey(1, 5, std::to_string(10000 + i));
  };
  // The half-open bounds select one route and span multiple bottom files.
  for (int j = 0; j < 4; ++j) {
    for (int i = 0; i < 512; ++i) {
      ASSERT_OK(db->Put(write, key(i), std::string(200, 'a' + j)));
    }
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  ASSERT_GE(engine->current_snapshot()->BottomFiles(0).size(), 2U);
  ASSERT_OK(db->DeleteRange(write, db->DefaultColumnFamily(), key(64), key(384)));
  const std::string from = key(0), through = key(512);
  const Slice lower(from), upper(through);
  const auto start = engine->GetMetrics().route_local_iter;
  for (bool ignore : {false, true}) {
    ReadOptions ro;
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;
    ro.ignore_range_deletions = ignore;
    std::unique_ptr<Iterator> it(db->NewIterator(ro));
    it->SeekToFirst();
    for (int i = 0; i < 512; ++i) {
      if (!ignore && 64 <= i && i < 384) continue;
      ASSERT_TRUE(it->Valid()) << i;
      ASSERT_EQ(key(i), it->key().ToString());
      it->Next();
    }
    EXPECT_FALSE(it->Valid());
    ASSERT_OK(it->status());
    it->SeekToLast();
    for (int i = 511; i >= 0; --i) {
      if (!ignore && 64 <= i && i < 384) continue;
      ASSERT_TRUE(it->Valid()) << i;
      ASSERT_EQ(key(i), it->key().ToString());
      it->Prev();
    }
    EXPECT_FALSE(it->Valid());
    ASSERT_OK(it->status());
  }
  EXPECT_GT(engine->GetMetrics().route_local_iter, start);
}

TEST(EpochNewPathTest, UniformRouteArithmeticMatchesWideReference) {
  for (uint32_t fanout : {2U, 4U, 8U}) {
    for (uint32_t stages : {2U, 3U, 4U}) {
      auto options = EpochOptions().epoch_slab_options;
      options.fanout = fanout;
      options.non_bottom_stages = stages;
      options.path_assignment_mode = PathAssignmentMode::kOrderedPrefix;
      options.route_router = NewGaussdbRouteRouter();
      epoch::PartitionMap map;
      ASSERT_OK(epoch::PartitionMap::Create(options, &map));
      const uint64_t routes = map.BottomRangeCount();
      const uint32_t bits = routes <= 256 ? 8 : 16;
      for (uint32_t high = 0; high != 256; ++high) {
        for (uint32_t low : {0U, 1U, 127U, 255U}) {
          std::string key(8, '\0');
          key[0] = static_cast<char>(high);
          key[1] = static_cast<char>(low);
          const uint64_t value = bits == 8 ? high : (high << 8) | low;
          const uint64_t expected = static_cast<uint64_t>(
              (static_cast<unsigned __int128>(value) * routes) >> bits);
          EXPECT_EQ(expected, map.AssignStableRoute(key));
          key.append(600, 'x');
          EXPECT_EQ(expected, map.AssignStableRoute(key));
        }
      }
      // The built-in router's short keys are still zero-padded, including
      // the empty key, rather than reading past their buffers.
      EXPECT_EQ(0U, map.AssignStableRoute(Slice()));
      for (uint32_t high = 0; high != 256; ++high) {
        const std::string key(1, static_cast<char>(high));
        const uint64_t value = bits == 8 ? high : high << 8;
        EXPECT_EQ(static_cast<uint64_t>(
                      (static_cast<unsigned __int128>(value) * routes) >> bits),
                  map.AssignStableRoute(key));
      }
    }
  }
}

TEST(EpochNewPathTest, RouteRouterGaussdbKeyEncoding) {
  auto raw = NewGaussdbRouteRouter();
  ASSERT_NE(raw, nullptr);
  EXPECT_STREQ(raw->Name(), "rocksdb.GaussdbRouteRouter.v1");
  const std::string key =
      GaussdbIndexKey(0x01020304u, 0x05060708u, "row");
  std::string route_key;
  raw->RouteKey(Slice(key), &route_key);
  // The route key is exactly the first 8 bytes of the user key.
  EXPECT_EQ(route_key,
            std::string("\x04\x03\x02\x01\x08\x07\x06\x05", 8));
  // Short keys are zero padded; the route key is always 8 bytes.
  raw->RouteKey(Slice("ab"), &route_key);
  EXPECT_EQ(route_key, std::string("ab\0\0\0\0\0\0", 8));
  for (size_t length = 0; length <= 256; ++length) {
    std::string member(length, '\0');
    for (size_t i = 0; i < length; ++i)
      member[i] = static_cast<char>((i * 131 + length) & 255);
    std::string expected, scratch = "untouched";
    raw->RouteKey(member, &expected);
    const Slice view = raw->RouteKeyView(member, &scratch);
    ASSERT_EQ(expected, view.ToString());
    if (length >= 8) {
      ASSERT_EQ(member.data(), view.data());
      ASSERT_EQ("untouched", scratch);
    }
    FullKeyRouteRouter materialized;
    ASSERT_EQ(member, materialized.RouteKeyView(member, &scratch).ToString());
    ASSERT_EQ(scratch.data(),
              materialized.RouteKeyView(member, &scratch).data());
  }
  // The built-in router keeps the ordered mapping: no route override.
  EXPECT_FALSE(raw->overrides_route_assignment());
  EXPECT_EQ(raw->AssignRoute(Slice(key), 4),
            EpochRouteRouter::kNoRouteOverride);
}

// The GaussDB router co-locates every key of one table on a single route and
// spreads tables with different db ids across the four uniform boundaries
// (0x40/0x80/0xC0). The switch is persisted and validated on reopen.
TEST(EpochNewPathTest, RouteRouterGaussdbColocatesTables) {
  const std::string path = TestPath("gaussdb_route");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;  // 4 bottom routes
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  // The GaussDB route gate restricts the engine to the CF named "index".
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(engine->column_family()->GetName(), "index");
  EXPECT_EQ(engine->column_family()->GetID(), handles[1]->GetID());
  const auto& gate_configs =
      EpochImpl(db.get())->TEST_EpochConfigs();
  EXPECT_EQ(gate_configs.count(handles[1]->GetID()), 1U);
  EXPECT_EQ(gate_configs.count(handles[0]->GetID()), 0U);
  ASSERT_NE(engine->partition_map().route_router(), nullptr);
  EXPECT_EQ(engine->partition_map().route_router_name(),
            "rocksdb.GaussdbRouteRouter.v1");

  const uint32_t db_ids[4] = {0, 64, 128, 192};  // one per uniform bucket
  std::map<std::string, std::string> expected;
  std::set<uint64_t> table_routes;
  for (uint32_t t = 0; t < 4; ++t) {
    uint64_t table_route = 0;
    for (uint32_t row = 0; row < 8; ++row) {
      const std::string key =
          GaussdbIndexKey(db_ids[t], 7 + t, "row-" + std::to_string(row));
      const std::string value = "v-" + std::to_string(t * 8 + row);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
      expected[key] = value;
      const uint64_t route =
          engine->partition_map().AssignStableRoute(Slice(key));
      if (row == 0) table_route = route;
      EXPECT_EQ(route, table_route)
          << "table " << t << " scattered across routes";
    }
    table_routes.insert(table_route);
  }
  EXPECT_EQ(table_routes.size(), 4U);
  // The default CF is outside the gate and stays fully native.
  ASSERT_OK(db->Put(WriteOptions(), handles[0], "default-cf-native", "d"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[0]));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(engine->column_family()->GetID(), handles[1]->GetID());
  std::set<uint64_t> reopened_routes;
  for (uint32_t t = 0; t < 4; ++t) {
    const std::string key = GaussdbIndexKey(db_ids[t], 7 + t, "row-0");
    reopened_routes.insert(
        engine->partition_map().AssignStableRoute(Slice(key)));
  }
  EXPECT_EQ(reopened_routes, table_routes);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  std::string default_value;
  ASSERT_OK(
      db->Get(ReadOptions(), handles[0], "default-cf-native", &default_value));
  EXPECT_EQ(default_value, "d");
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// A custom router is identified by Name() + EncodeConfig(); the identity is
// persisted with the partition map and validated byte-for-byte on reopen.
namespace {
class TestIdentityRouteRouter final : public EpochRouteRouter {
 public:
  TestIdentityRouteRouter(std::string name, uint32_t marker)
      : name_(std::move(name)), marker_(marker) {}

  const char* Name() const override { return name_.c_str(); }

  void EncodeConfig(std::string* out) const override {
    out->clear();
    PutFixed32(out, marker_);
  }

  void RouteKey(const Slice& user_key, std::string* out) const override {
    // Identity on the first byte: monotone under the bytewise comparator.
    out->clear();
    if (!user_key.empty()) out->push_back(user_key[0]);
  }

 private:
  std::string name_;
  uint32_t marker_;
};
}  // namespace

TEST(EpochNewPathTest, RouteRouterIdentityIsPersistedAndValidated) {
  const std::string path = TestPath("route_router_persist");
  auto router_a =
      std::make_shared<TestIdentityRouteRouter>("test.identity.router.A", 1);
  auto router_b =
      std::make_shared<TestIdentityRouteRouter>("test.identity.router.B", 1);
  auto router_a2 =
      std::make_shared<TestIdentityRouteRouter>("test.identity.router.A", 2);

  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.route_router = router_a;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(engine->partition_map().route_router_name(),
            "test.identity.router.A");
  ASSERT_OK(db->Put(WriteOptions(), "a-key", "v"));
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();

  // Same identity reopens.
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);

  // A different name, a different config, and no router all fail.
  raw = nullptr;
  Options other = options;
  other.epoch_slab_options.route_router = router_b;
  ASSERT_NOK(OpenEpochDB(other, path, &raw));
  raw = nullptr;
  other = options;
  other.epoch_slab_options.route_router = router_a2;
  ASSERT_NOK(OpenEpochDB(other, path, &raw));
  raw = nullptr;
  other = options;
  other.epoch_slab_options.route_router = nullptr;
  ASSERT_NOK(OpenEpochDB(other, path, &raw));
}

// A router lets the engine accept a non-bytewise user comparator (the router
// contract keeps route boundaries prefix-comparable); the GaussDB index
// tuple comparator (metadata memcmp, then numeric attribute) exercises it.
TEST(EpochNewPathTest, RouteRouterGaussdbWithCustomComparator) {
  const std::string path = TestPath("gaussdb_route_custom_cmp");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(engine->column_family()->GetName(), "index");

  std::map<std::string, std::string> expected;
  std::set<uint64_t> table_routes;
  for (uint32_t t = 0; t < 4; ++t) {
    const uint32_t db_id = t * 64;
    for (uint32_t attribute = 0; attribute < 6; ++attribute) {
      const std::string key = GaussdbIndexKey(
          db_id, 3, "attr-" + std::to_string(attribute) + "-payload");
      const std::string value =
          "cmp-" + std::to_string(t) + "-" + std::to_string(attribute);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
      expected[key] = value;
    }
    table_routes.insert(engine->partition_map().AssignStableRoute(
        Slice(GaussdbIndexKey(db_id, 3, "attr-0-payload"))));
  }
  EXPECT_EQ(table_routes.size(), 4U);
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// Regression (GaussDB integration core dumps): a range-tombstone flush must
// not hand the synthetic route boundaries to the CF comparator, and the
// compaction leaf clipping must use real leaf keys. The strict comparator
// records every comparison whose operand lacks the packed 8-byte meta prefix
// (route boundaries are 1 byte with the default fanout/stage settings); a
// regression fails this test before the process would abort in GaussDB.
TEST(EpochNewPathTest, GaussdbGateStrictComparatorRangeDelete) {
  const std::string path = TestPath("gaussdb_strict_cmp_delrange");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;  // 4 bottom routes
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");

  IndexTupleLikeComparator::ResetViolations();
  const Comparator* cmp = IndexTupleLikeComparator::Get();

  std::map<std::string, std::string> expected;
  for (uint32_t t = 0; t < 8; ++t) {
    for (uint32_t r = 0; r < 6; ++r) {
      const std::string key = GaussdbIndexKey(
          t * 32, 7, "row-" + std::to_string(r) + "-payload");
      const std::string value =
          "v-" + std::to_string(t) + "-" + std::to_string(r);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
      expected[key] = value;
    }
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));

  // The tombstone endpoints are real CF keys; the route boundary it is
  // clipped against is synthetic.
  const std::string del_begin = GaussdbIndexKey(64, 7, "row-2-payload");
  const std::string del_end = GaussdbIndexKey(64, 7, "row-4-payload");
  auto deleted = [&](const std::string& key) {
    return cmp->Compare(key, del_begin) >= 0 &&
           cmp->Compare(key, del_end) < 0;
  };
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1], del_begin, del_end));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));

  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());

  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (const auto& entry : expected) {
    std::string value;
    const Status s = db->Get(ReadOptions(), handles[1], entry.first, &value);
    if (deleted(entry.first)) {
      EXPECT_TRUE(s.IsNotFound()) << entry.first;
    } else {
      ASSERT_OK(s) << entry.first;
      EXPECT_EQ(value, entry.second);
    }
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (const auto& entry : expected) {
    std::string value;
    const Status s = db->Get(ReadOptions(), handles[1], entry.first, &value);
    if (deleted(entry.first)) {
      EXPECT_TRUE(s.IsNotFound()) << entry.first;
    } else {
      ASSERT_OK(s) << entry.first;
      EXPECT_EQ(value, entry.second);
    }
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// The GaussDB route gate activates epoch only when the managed CF exists: a
// database without an "index" CF silently stays on native leveling, and no
// epoch config is persisted anywhere.
TEST(EpochNewPathTest, GaussdbGateWithoutIndexCfStaysNative) {
  const std::string path = TestPath("gaussdb_gate_no_index");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  EXPECT_EQ(impl->epoch_engine(), nullptr);
  EXPECT_TRUE(impl->TEST_EpochConfigs().empty());

  std::map<std::string, std::string> expected;
  for (int i = 0; i < 64; ++i) {
    const std::string key = "native-" + std::to_string(i);
    const std::string value = "native-value-" + std::to_string(i);
    ASSERT_OK(db->Put(WriteOptions(), key, value));
    expected[key] = value;
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  impl = EpochImpl(db.get());
  EXPECT_EQ(impl->epoch_engine(), nullptr);
  EXPECT_TRUE(impl->TEST_EpochConfigs().empty());
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
}

// An empty "index" CF created after a native first open is picked up by the
// gate on the next open: the config is generated and persisted then, and the
// engine takes over from that point on.
TEST(EpochNewPathTest, GaussdbGateEmptyIndexCfActivatesOnReopen) {
  const std::string path = TestPath("gaussdb_gate_late_empty_index");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_EQ(EpochImpl(db.get())->epoch_engine(), nullptr);
  ColumnFamilyHandle* index_handle = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ReadIndexCfOptions(options), "index",
                                   &index_handle));
  delete index_handle;
  index_handle = nullptr;
  db.reset();

  options.create_if_missing = false;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  EXPECT_EQ(impl->epoch_engine()->column_family()->GetName(), "index");
  EXPECT_EQ(impl->TEST_EpochConfigs().count(handles[1]->GetID()), 1U);

  ASSERT_OK(db->Put(WriteOptions(), handles[1], "gated-key", "gated-value"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(20000));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "gated-key", &value));
  EXPECT_EQ(value, "gated-value");
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  // The generated config persists: the same open validates and activates.
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  ASSERT_NE(EpochImpl(db.get())->epoch_engine(), nullptr);
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "gated-key", &value));
  EXPECT_EQ(value, "gated-value");
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

namespace {
void ExpectForcedEpochIndexTableOptions(const Options& options) {
  const auto* table = options.table_factory->GetOptions<RouteReadTableOptions>();
  ASSERT_NE(table, nullptr);
  EXPECT_EQ(table->block_cache, nullptr);
  EXPECT_FALSE(table->cache_index_and_filter_blocks);
  EXPECT_EQ(table->prepared_columns, 16U);
  EXPECT_EQ(table->upper_columns, 14U);
  EXPECT_EQ(table->bottom_columns, 9U);
}

void ExpectCallerTableOptions(const Options& options) {
  const auto* table_options =
      options.table_factory->GetOptions<BlockBasedTableOptions>();
  ASSERT_NE(table_options, nullptr);
  EXPECT_FALSE(table_options->no_block_cache);
  EXPECT_TRUE(table_options->cache_index_and_filter_blocks);
  EXPECT_TRUE(table_options->pin_l0_filter_and_index_blocks_in_cache);
  auto role_options =
      table_options->cache_usage_options.options_overrides.find(
          CacheEntryRole::kBlockBasedTableReader);
  ASSERT_NE(role_options,
            table_options->cache_usage_options.options_overrides.end());
  EXPECT_EQ(role_options->second.charged,
            CacheEntryRoleOptions::Decision::kEnabled);
}

// Caller options that would keep index/filter blocks in the block cache. The
// epoch engine must override them on the "index" CF only.
Options EpochCacheOptions(const std::shared_ptr<Cache>& block_cache = nullptr,
                          bool pin_l0 = true) {
  Options options = EpochOptions();
  BlockBasedTableOptions table_options;
  table_options.block_cache =
      block_cache != nullptr ? block_cache : NewLRUCache(8 << 20);
  table_options.cache_index_and_filter_blocks = true;
  table_options.pin_l0_filter_and_index_blocks_in_cache = pin_l0;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  table_options.cache_usage_options.options_overrides.insert(
      {CacheEntryRole::kBlockBasedTableReader,
       CacheEntryRoleOptions{CacheEntryRoleOptions::Decision::kEnabled}});
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  return options;
}

struct CfReaderMemory {
  size_t files = 0;
  size_t reader_mem = 0;
  size_t index_size = 0;
  size_t filter_size = 0;
};

// Loads every live file of `cfd` through the column family's own TableCache
// (and therefore its own table options) and sums the TableReader memory usage
// reported by the reader plus the index/filter sizes recorded in the file
// properties. `TableCache::GetMemoryUsageByTableReader` returns the reader's
// `ApproximateMemoryUsage`, which counts an index/filter block only when the
// reader owns it (CachableEntry::GetOwnValue, i.e. not in a block cache).
void AddCfReaderMemory(ColumnFamilyData* cfd, CfReaderMemory* out) {
  TableCache* table_cache = cfd->table_cache();
  const VersionStorageInfo* vstorage = cfd->current()->storage_info();
  for (int level = 0; level < vstorage->num_levels(); ++level) {
    for (const FileMetaData* file : vstorage->LevelFiles(level)) {
      std::shared_ptr<const TableProperties> properties;
      Status s = table_cache->GetTableProperties(
          FileOptions(), cfd->internal_comparator(), *file, &properties);
      if (!s.ok() || properties == nullptr) {
        continue;
      }
      out->index_size += properties->index_size;
      out->filter_size += properties->filter_size;
      out->reader_mem += table_cache->GetMemoryUsageByTableReader(
          FileOptions(), cfd->internal_comparator(), *file);
      ++out->files;
    }
  }
}
}  // namespace

// The epoch engine owns the "index" CF: opening it forces no_block_cache and
// cache_index_and_filter_blocks=false regardless of the caller's options, so
// index/filter blocks live in TableReader memory. Other CFs keep the caller's
// table options.
TEST(EpochNewPathTest, GaussdbGateForcesIndexCfNoBlockCache) {
  const std::string path = TestPath("gaussdb_gate_force_cache");
  Options options = EpochCacheOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_NE(EpochImpl(db.get())->epoch_engine(), nullptr);
  ExpectCallerTableOptions(db->GetOptions(handles[0]));
  ExpectForcedEpochIndexTableOptions(db->GetOptions(handles[1]));

  // The forced layout is fully functional for the epoch write/read path.
  ASSERT_OK(db->Put(WriteOptions(), handles[1], "forced-key", "forced-value"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(EpochImpl(db.get())->epoch_engine()->WaitForCompactionDrain(20000));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "forced-key", &value));
  EXPECT_EQ(value, "forced-value");
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();

  // Reopen validates the persisted epoch config and re-forces the layout.
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  ASSERT_NE(EpochImpl(db.get())->epoch_engine(), nullptr);
  ExpectCallerTableOptions(db->GetOptions(handles[0]));
  ExpectForcedEpochIndexTableOptions(db->GetOptions(handles[1]));
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "forced-key", &value));
  EXPECT_EQ(value, "forced-value");
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
}

// The epoch engine owns compaction for the "index" CF, so the route gate
// force-sets disable_auto_compactions=true instead of validating the caller's
// value: opening cannot be blocked by a caller that enables auto compaction,
// and runtime enable requests (DB::SetOptions / DB::EnableAutoCompaction and
// the GaussDB startup GaussdbTxnDB::EnableAutoCompactionBatched reached via
// KVStore::SetAutoCompaction(true)) are forced back off instead of persisting
// a conflicting value.
TEST(EpochNewPathTest, GaussdbGateForcesAutoCompactionOff) {
  const std::string path = TestPath("gaussdb_gate_force_auto_compaction_off");
  Options options = EpochOptions();
  options.disable_auto_compactions = false;  // the caller tries to enable it
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  // The managed CF was forced off despite the caller's false; the default CF
  // keeps the caller's value.
  EXPECT_TRUE(db->GetOptions(handles[1]).disable_auto_compactions);
  EXPECT_FALSE(db->GetOptions(handles[0]).disable_auto_compactions);

  // Runtime enable requests on the managed CF are forced back to disabled
  // instead of failing or persisting a conflicting value.
  ASSERT_OK(
      db->SetOptions(handles[1], {{"disable_auto_compactions", "false"}}));
  EXPECT_TRUE(db->GetOptions(handles[1]).disable_auto_compactions);
  ASSERT_OK(db->EnableAutoCompaction({handles[1]}));
  EXPECT_TRUE(db->GetOptions(handles[1]).disable_auto_compactions);
  // GaussDB startup path: GaussdbTxnDB::EnableAutoCompactionBatched. The
  // production entry is private; the TEST_ wrapper exists only in debug
  // builds, so this sub-check is debug-only (Release still covers the
  // DB::EnableAutoCompaction / SetOptions funnel above).
#ifndef NDEBUG
  ASSERT_OK(impl->TEST_EnableAutoCompactionBatched({handles[1]}));
  EXPECT_TRUE(db->GetOptions(handles[1]).disable_auto_compactions);
#endif

  // The managed CF stays fully functional after the forced writes.
  ASSERT_OK(db->Put(WriteOptions(), handles[1], "auto-compaction-key", "value"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(20000));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "auto-compaction-key", &value));
  EXPECT_EQ(value, "value");
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();

  // Reopen with the caller still asking for auto compactions: the option is
  // forced off again and the open succeeds (no "must be true" rejection).
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  ASSERT_NE(EpochImpl(db.get())->epoch_engine(), nullptr);
  EXPECT_TRUE(db->GetOptions(handles[1]).disable_auto_compactions);
  EXPECT_FALSE(db->GetOptions(handles[0]).disable_auto_compactions);
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
}

// Physical proof of the forced layout. `BlockBasedTable::ApproximateMemoryUsage`
// counts an index/filter block only while the TableReader owns it (a cached
// block is counted by the block cache instead), and the block cache records
// BLOCK_CACHE_INDEX_ADD/BLOCK_CACHE_FILTER_ADD per metadata insertion. So,
// after opening every live reader of both column families through their own
// TableCaches:
//   * epoch "index" CF (forced: no_block_cache, cache_index_and_filter_blocks
//     = false): reader memory covers the files' index+filter bytes, and the
//     block cache saw nothing at all (not even from the flush-path readers);
//   * native default CF (caller options: cache_index_and_filter_blocks=true,
//     same cache): reader memory does NOT cover the metadata, and the cache
//     received it (flush self-verification, L0 metadata prefetch), so cache
//     usage and add counters moved since open.
TEST(EpochNewPathTest, GaussdbGateIndexCfMetadataResidentInReader) {
  const std::string path = TestPath("gaussdb_gate_reader_resident");
  std::shared_ptr<Cache> caller_cache = NewLRUCache(16 << 20);
  Options options = EpochCacheOptions(caller_cache, /*pin_l0=*/false);
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  options.statistics = CreateDBStatistics();
  // One memtable-sized file per CF keeps the index/filter bytes large relative
  // to the per-reader fixed overhead the memory usage also counts.
  options.write_buffer_size = 1 << 20;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);

  const int kKeys = 20000;
  // Snapshot right after open: the flush path will later route the default
  // CF's own new files through the caller cache (BuildTable's post-build
  // reader open plus VersionBuilder's L0 metadata prefetch), both using the
  // native options.
  const size_t usage_after_open = caller_cache->GetUsage();
  const uint64_t index_add_after_open =
      options.statistics->getTickerCount(BLOCK_CACHE_INDEX_ADD);
  const uint64_t filter_add_after_open =
      options.statistics->getTickerCount(BLOCK_CACHE_FILTER_ADD);
  for (int i = 0; i < kKeys; ++i) {
    const std::string key = "resident-" + std::to_string(i * 7);
    const std::string value(64, 'v');
    ASSERT_OK(db->Put(WriteOptions(), handles[0], key, value));
    ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[0]));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(60000));

  auto* index_cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles[1])->cfd();
  auto* default_cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(handles[0])->cfd();

  // ---- Native default CF with the same caller options. ----
  // The workload above already made the default CF's own files go through
  // the caller cache (flush self-verification and L0 metadata prefetch), so
  // cache usage and metadata counters moved since open.
  const size_t usage_before_default = caller_cache->GetUsage();
  const uint64_t index_add_before_default =
      options.statistics->getTickerCount(BLOCK_CACHE_INDEX_ADD);
  const uint64_t filter_add_before_default =
      options.statistics->getTickerCount(BLOCK_CACHE_FILTER_ADD);
  CfReaderMemory default_mem;
  AddCfReaderMemory(default_cfd, &default_mem);
  ASSERT_GT(default_mem.files, 0U);
  ASSERT_GT(default_mem.index_size, 0U);
  ASSERT_GT(default_mem.filter_size, 0U);
  // cache_index_and_filter_blocks=true: the metadata lives in the block
  // cache, not in the reader, so the reader's own usage stays below the
  // metadata size, while the cache and its counters moved.
  EXPECT_LT(default_mem.reader_mem,
            default_mem.index_size + default_mem.filter_size);
  EXPECT_GT(usage_before_default, usage_after_open);
  EXPECT_GT(index_add_before_default, index_add_after_open);
  EXPECT_GT(filter_add_before_default, filter_add_after_open);

  // ---- Forced "index" CF: metadata owned by the TableReaders. ----
  const size_t usage_before_index = caller_cache->GetUsage();
  const uint64_t index_add_before_index =
      options.statistics->getTickerCount(BLOCK_CACHE_INDEX_ADD);
  const uint64_t filter_add_before_index =
      options.statistics->getTickerCount(BLOCK_CACHE_FILTER_ADD);
  CfReaderMemory index_mem;
  AddCfReaderMemory(index_cfd, &index_mem);
  ASSERT_GT(index_mem.files, 0U);
  EXPECT_EQ(index_mem.index_size, 0U);
  EXPECT_EQ(index_mem.filter_size, 0U);
  EXPECT_GT(index_mem.reader_mem, 0U);
  // The reader's own accounting covers the files' index+filter bytes...
  EXPECT_GE(index_mem.reader_mem, index_mem.index_size + index_mem.filter_size);
  // ...and none of it reached the block cache. The epoch CF's writes,
  // flushes, compaction reads and reader opens all ran with the forced
  // no_block_cache layout, so even the flush self-verification readers never
  // touched the caller cache.
  EXPECT_EQ(caller_cache->GetUsage(), usage_before_index);
  EXPECT_EQ(options.statistics->getTickerCount(BLOCK_CACHE_INDEX_ADD),
            index_add_before_index);
  EXPECT_EQ(options.statistics->getTickerCount(BLOCK_CACHE_FILTER_ADD),
            filter_add_before_index);

  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
}

// The forced "index" CF must leave the block cache completely untouched for
// the whole workload: writes, epoch flushes/compaction, point reads,
// iteration, MultiGet and range tombstones must not move the caller cache
// usage nor any block-cache ticker (adds, bytes, hits, misses). The same
// workload on the native default CF through the same cache proves the
// instrumentation is live.
TEST(EpochNewPathTest, GaussdbGateIndexCfNoBlockCacheTraffic) {
  const std::string path = TestPath("gaussdb_gate_zero_cache_traffic");
  std::shared_ptr<Cache> caller_cache = NewLRUCache(16 << 20);
  Options options = EpochCacheOptions(caller_cache, /*pin_l0=*/false);
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  options.statistics = CreateDBStatistics();
  options.write_buffer_size = 1 << 20;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  Statistics* stats = options.statistics.get();

  struct Traffic {
    size_t usage;
    uint64_t add, index_add, filter_add, data_add, bytes_write, hit, miss;
  };
  auto snap = [&]() {
    Traffic t;
    t.usage = caller_cache->GetUsage();
    t.add = stats->getTickerCount(BLOCK_CACHE_ADD);
    t.index_add = stats->getTickerCount(BLOCK_CACHE_INDEX_ADD);
    t.filter_add = stats->getTickerCount(BLOCK_CACHE_FILTER_ADD);
    t.data_add = stats->getTickerCount(BLOCK_CACHE_DATA_ADD);
    t.bytes_write = stats->getTickerCount(BLOCK_CACHE_BYTES_WRITE);
    t.hit = stats->getTickerCount(BLOCK_CACHE_HIT);
    t.miss = stats->getTickerCount(BLOCK_CACHE_MISS);
    return t;
  };
  const auto make_key = [](int i) {
    return "resident-" + std::to_string(i * 7);
  };
  const std::string value(64, 'v');

  // ---- Epoch "index" CF workload. ----
  const Traffic before_index = snap();
  // Wave 1: fill, range tombstone, flush, drain (epoch compaction reads the
  // CF's own files through the forced table options).
  for (int i = 0; i < 10000; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], make_key(i), value));
  }
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1], "resident-05000",
                            "resident-15000"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(60000));

  // Point reads (filter + index + data block).
  std::string got;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "resident-0", &got));
  EXPECT_EQ(got, value);
  ASSERT_TRUE(
      db->Get(ReadOptions(), handles[1], "resident-1400", &got).IsNotFound());
  // Iteration over index, data blocks and range tombstones.
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      ++n;
    }
    ASSERT_GT(n, 0U);
    it->Seek("resident-7000");
    ASSERT_TRUE(it->Valid());
  }
  // MultiGet.
  {
    std::vector<std::string> key_strs;
    key_strs.reserve(32);
    std::vector<Slice> keys;
    keys.reserve(32);
    for (int i = 0; i < 32; ++i) {
      key_strs.push_back(make_key(i));
      keys.emplace_back(key_strs.back());
    }
    std::vector<std::string> values;
    std::vector<Status> statuses = db->MultiGet(
        ReadOptions(),
        std::vector<ColumnFamilyHandle*>(keys.size(), handles[1]), keys,
        &values);
    ASSERT_EQ(statuses.size(), keys.size());
  }
  // Wave 2: more writes force epoch compaction over wave 1's files.
  for (int i = 10000; i < 20000; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], make_key(i), value));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(60000));
  ASSERT_OK(db->Get(ReadOptions(), handles[1], make_key(15000), &got));
  EXPECT_EQ(got, value);

  const Traffic after_index = snap();
  EXPECT_EQ(after_index.usage, before_index.usage);
  EXPECT_EQ(after_index.add, before_index.add);
  EXPECT_EQ(after_index.index_add, before_index.index_add);
  EXPECT_EQ(after_index.filter_add, before_index.filter_add);
  EXPECT_EQ(after_index.data_add, before_index.data_add);
  EXPECT_EQ(after_index.bytes_write, before_index.bytes_write);
  EXPECT_EQ(after_index.hit, before_index.hit);
  EXPECT_EQ(after_index.miss, before_index.miss);

  // ---- Control: the same cache sees the native default CF's traffic. ----
  const Traffic before_default = snap();
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), handles[0], make_key(i), value));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[0]));
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[0]));
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      ++n;
    }
    ASSERT_GT(n, 0U);
  }
  const Traffic after_default = snap();
  EXPECT_GT(after_default.usage, before_default.usage);
  EXPECT_GT(after_default.add, before_default.add);
  EXPECT_GT(after_default.index_add + after_default.filter_add,
            before_default.index_add + before_default.filter_add);

  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
}

// A caller layout that explicitly asks for partitioned metadata
// (kTwoLevelIndexSearch + partition_filters, whose partitions normally live
// in the block cache) still gets the forced no_block_cache layout on the
// "index" CF and still leaves the caller cache completely untouched. The
// partitioning options themselves are intentionally preserved, not forced:
// partition blocks are then read on demand instead of being resident.
TEST(EpochNewPathTest, GaussdbGateIndexCfPartitionedCallerNoBlockCacheTraffic) {
  const std::string path = TestPath("gaussdb_gate_zero_cache_traffic_part");
  std::shared_ptr<Cache> caller_cache = NewLRUCache(16 << 20);
  Options options = EpochOptions();
  BlockBasedTableOptions caller_table_options;
  caller_table_options.block_cache = caller_cache;
  caller_table_options.cache_index_and_filter_blocks = true;
  caller_table_options.pin_l0_filter_and_index_blocks_in_cache = false;
  caller_table_options.filter_policy.reset(NewBloomFilterPolicy(10));
  caller_table_options.index_type =
      BlockBasedTableOptions::kTwoLevelIndexSearch;
  caller_table_options.partition_filters = true;
  // Small metadata blocks keep many index/filter partitions per file so the
  // partitioned read paths are actually exercised.
  caller_table_options.metadata_block_size = 256;
  caller_table_options.cache_usage_options.options_overrides.insert(
      {CacheEntryRole::kBlockBasedTableReader,
       CacheEntryRoleOptions{CacheEntryRoleOptions::Decision::kEnabled}});
  options.table_factory.reset(NewBlockBasedTableFactory(caller_table_options));
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  options.statistics = CreateDBStatistics();
  options.write_buffer_size = 1 << 20;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* impl = EpochImpl(db.get());
  ASSERT_NE(impl->epoch_engine(), nullptr);
  Statistics* stats = options.statistics.get();

  // The managed CF has only the external reader; native partitioned
  // index/filter settings belong to the ordinary default CF.
  ExpectForcedEpochIndexTableOptions(db->GetOptions(handles[1]));

  struct Traffic {
    size_t usage;
    uint64_t add, index_add, filter_add, data_add, bytes_write, hit, miss;
  };
  auto snap = [&]() {
    Traffic t;
    t.usage = caller_cache->GetUsage();
    t.add = stats->getTickerCount(BLOCK_CACHE_ADD);
    t.index_add = stats->getTickerCount(BLOCK_CACHE_INDEX_ADD);
    t.filter_add = stats->getTickerCount(BLOCK_CACHE_FILTER_ADD);
    t.data_add = stats->getTickerCount(BLOCK_CACHE_DATA_ADD);
    t.bytes_write = stats->getTickerCount(BLOCK_CACHE_BYTES_WRITE);
    t.hit = stats->getTickerCount(BLOCK_CACHE_HIT);
    t.miss = stats->getTickerCount(BLOCK_CACHE_MISS);
    return t;
  };
  const auto make_key = [](int i) {
    return "part-" + std::to_string(i * 7);
  };
  const std::string value(64, 'v');

  const Traffic before_index = snap();
  for (int i = 0; i < 8000; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], make_key(i), value));
  }
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1], "part-05000",
                            "part-15000"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(60000));
  std::string got;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], "part-0", &got));
  EXPECT_EQ(got, value);
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      ++n;
    }
    ASSERT_GT(n, 0U);
    it->Seek("part-7000");
    ASSERT_TRUE(it->Valid());
  }
  {
    std::vector<std::string> key_strs;
    key_strs.reserve(32);
    std::vector<Slice> keys;
    keys.reserve(32);
    for (int i = 0; i < 32; ++i) {
      key_strs.push_back(make_key(i));
      keys.emplace_back(key_strs.back());
    }
    std::vector<std::string> values;
    std::vector<Status> statuses = db->MultiGet(
        ReadOptions(),
        std::vector<ColumnFamilyHandle*>(keys.size(), handles[1]), keys,
        &values);
    ASSERT_EQ(statuses.size(), keys.size());
  }
  // Second wave forces epoch compaction over the first wave's partitioned
  // files.
  for (int i = 8000; i < 16000; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], make_key(i), value));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(impl->epoch_engine()->WaitForCompactionDrain(60000));
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
    }
  }

  const Traffic after_index = snap();
  EXPECT_EQ(after_index.usage, before_index.usage);
  EXPECT_EQ(after_index.add, before_index.add);
  EXPECT_EQ(after_index.index_add, before_index.index_add);
  EXPECT_EQ(after_index.filter_add, before_index.filter_add);
  EXPECT_EQ(after_index.data_add, before_index.data_add);
  EXPECT_EQ(after_index.bytes_write, before_index.bytes_write);
  EXPECT_EQ(after_index.hit, before_index.hit);
  EXPECT_EQ(after_index.miss, before_index.miss);

  // Exercise multiple physical data blocks in the new format. Native
  // index/filter partitions must be absent from every managed SST.
  TablePropertiesCollection table_props;
  ASSERT_OK(db->GetPropertiesOfAllTables(handles[1], &table_props));
  ASSERT_GT(table_props.size(), 0U);
  uint64_t data_blocks = 0;
  for (const auto& entry : table_props) {
    data_blocks += entry.second->num_data_blocks;
    EXPECT_EQ(0U, entry.second->index_size);
    EXPECT_EQ(0U, entry.second->filter_size);
    EXPECT_EQ(0U, entry.second->index_partitions);
  }
  EXPECT_GT(data_blocks, table_props.size());

  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
}

// Creating the "index" CF after the DB is already open takes the same forced
// path as opening it from the descriptor list.
TEST(EpochNewPathTest, GaussdbGateForcesLateIndexCfNoBlockCache) {
  const std::string path = TestPath("gaussdb_gate_force_cache_late");
  Options options = EpochCacheOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ExpectCallerTableOptions(db->GetOptions(db->DefaultColumnFamily()));

  ColumnFamilyHandle* index_handle = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ReadIndexCfOptions(options), "index",
                                   &index_handle));
  ExpectForcedEpochIndexTableOptions(db->GetOptions(index_handle));
  delete index_handle;
  db.reset();
}

// Compaction/scatter installs on the "index" CF must write Manifest edits
// that name the CF. A missing column family id makes recovery attribute the
// file deletions to the default CF, so the reopen fails with a VersionBuilder
// corruption (docs/epoch_gaussdb_route_design.md section 8).
TEST(EpochNewPathTest, GaussdbGateIndexCfCompactsAndReopens) {
  const std::string path = TestPath("gaussdb_gate_compact_reopen");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 4 << 10;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);

  std::map<std::string, std::string> expected;
  auto write_range = [&](int begin, int end) {
    for (int i = begin; i < end; ++i) {
      const std::string key =
          "key-" + std::to_string(i) + std::string(32, '0');
      const std::string value = "value-" + std::to_string(i);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
      expected[key] = value;
    }
    ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
    ASSERT_OK(engine->WaitForCompactionDrain(30000));
  };
  // Two rounds force at least one scatter/compaction install with deletions.
  write_range(0, 2000);
  write_range(2000, 4000);
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// Native manual compaction on the epoch-managed "index" CF would install
// files without Epoch placement facts and break the next recovery. The manual
// entry points must reject it, while other CFs in the same DB stay native.
TEST(EpochNewPathTest, GaussdbGateManualCompactionIsNotSupported) {
  const std::string path = TestPath("gaussdb_gate_manual_compact_rejected");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 4 << 10;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_NE(EpochImpl(db.get())->epoch_engine(), nullptr);

  for (int i = 0; i < 200; ++i) {
    const std::string key = "key-" + std::to_string(i) + std::string(32, '0');
    ASSERT_OK(
        db->Put(WriteOptions(), handles[1], key, "value-" + std::to_string(i)));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));

  Status s =
      db->CompactRange(CompactRangeOptions(), handles[1], nullptr, nullptr);
  EXPECT_TRUE(s.IsNotSupported()) << s.ToString();

  std::vector<std::string> out_names;
  CompactionJobInfo job_info;
  s = db->CompactFiles(CompactionOptions(), handles[1], {}, 0, 0, &out_names,
                       &job_info);
  EXPECT_TRUE(s.IsNotSupported()) << s.ToString();

  // The default CF is not epoch-managed and stays fully native.
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), handles[0], nullptr,
                             nullptr));

  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// Data safety: if the "index" CF already holds natively laid out files but has
// no persisted epoch config, the gate refuses to take it over.
TEST(EpochNewPathTest, GaussdbGateNonEmptyIndexCfWithoutConfigFails) {
  const std::string path = TestPath("gaussdb_gate_nonempty_index");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ColumnFamilyHandle* index_handle = nullptr;
  ASSERT_OK(db->CreateColumnFamily(ReadIndexCfOptions(options), "index",
                                   &index_handle));
  ASSERT_OK(db->Put(WriteOptions(), index_handle, "native", "v"));
  ASSERT_OK(db->Flush(FlushOptions(), index_handle));
  delete index_handle;
  index_handle = nullptr;
  db.reset();

  options.create_if_missing = false;
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  raw = nullptr;
  ASSERT_NOK(DB::Open(options, path, cf_descs, &handles, &raw));
}

// Custom comparators are supported together with the built-in GaussDB route
// rule: the index tuple comparator (metadata memcmp, numeric attribute,
// bytewise fallback) orders user keys consistently with the leading-byte
// route boundaries, so routing and compaction stay correct.
TEST(EpochNewPathTest, CustomComparatorWithGaussdbRouterSupported) {
  const std::string path = TestPath("custom_comparator_default_route");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(engine->partition_map().route_router_name(),
            "rocksdb.GaussdbRouteRouter.v1");
  std::map<std::string, std::string> expected;
  for (uint32_t t = 0; t < 4; ++t) {
    const uint32_t db_id = t * 64;
    for (uint32_t attribute = 0; attribute < 6; ++attribute) {
      const std::string key = GaussdbIndexKey(
          db_id, 3, "attr-" + std::to_string(attribute) + "-payload");
      const std::string value =
          "plain-" + std::to_string(t) + "-" + std::to_string(attribute);
      ASSERT_OK(db->Put(WriteOptions(), key, value));
      expected[key] = value;
    }
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
  db.reset();
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }
}

// Range tombstones spanning several final leaves stay correct while the
// parallel leaf executor runs: covered keys are absent, uncovered keys and
// later writes survive, in memory and across reopen.
TEST(EpochNewPathTest, DeleteRangeAcrossLeavesWithParallelCompaction) {
  const std::string path = TestPath("range_parallel_leaves");
  Options options = EpochOptions();
  options.max_background_jobs = 8;
  options.max_background_compactions = 8;
  options.max_background_flushes = 4;
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Put(WriteOptions(), "\xfflate", "late"));
  ASSERT_OK(db->Flush(FlushOptions()));
  // Covers all four ordered leaves (split bytes are 0x40/0x80/0xc0).
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'), std::string(1, '\xff')));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "\x81new", "new"));
  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "post-" + std::to_string(i), "p"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  const epoch::EpochEngineMetrics m = engine->GetMetrics();
  ASSERT_GT(m.scatter_job_count, 0U);
  EXPECT_GE(m.leaf_job_peak_in_flight, 2U);
  std::string value;
  for (int i = 0; i < 4; ++i) {
    EXPECT_TRUE(db->Get(ReadOptions(),
                        std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                        &value)
                    .IsNotFound());
  }
  ASSERT_OK(db->Get(ReadOptions(), "\x81new", &value));
  EXPECT_EQ(value, "new");
  ASSERT_OK(db->Get(ReadOptions(), "\xfflate", &value));
  EXPECT_EQ(value, "late");
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  for (int i = 0; i < 4; ++i) {
    EXPECT_TRUE(db->Get(ReadOptions(),
                        std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                        &value)
                    .IsNotFound());
  }
  ASSERT_OK(db->Get(ReadOptions(), "\x81new", &value));
  EXPECT_EQ(value, "new");
  ASSERT_OK(db->Get(ReadOptions(), "\xfflate", &value));
  EXPECT_EQ(value, "late");
}



// Regression: a wide range tombstone covering every ordered route (including
// the open-ended last route) must survive stage/sink compactions and reopen.
// The tombstone SST's route side block previously dropped the last route
// because the "entirely before/after" guards used the wrong KeyRange bound
// flags, so after recovery the covered point was read back.
TEST(EpochNewPathTest, WideCrossRouteTombstoneSurvivesCompactionAndReopen) {
  const std::string path = TestPath("wide_tombstone_reopen");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Put(WriteOptions(), "\xfflate", "late"));
  ASSERT_OK(db->Flush(FlushOptions()));
  // Covers all four ordered leaves (split bytes are 0x40/0x80/0xc0); the
  // upper endpoint is exclusive.
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'), std::string(1, '\xff')));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), "\x81new", "new"));
  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "post-" + std::to_string(i), "p"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  const auto verify = [&](const char* phase) {
    SCOPED_TRACE(phase);
    std::string value;
    for (int i = 0; i < 4; ++i) {
      EXPECT_TRUE(db->Get(ReadOptions(),
                          std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                          &value)
                      .IsNotFound());
    }
    ASSERT_OK(db->Get(ReadOptions(), "\x81new", &value));
    EXPECT_EQ(value, "new");
    ASSERT_OK(db->Get(ReadOptions(), "\xfflate", &value));
    EXPECT_EQ(value, "late");
    ASSERT_OK(db->Get(ReadOptions(), "post-7", &value));
    EXPECT_EQ(value, "p");
  };
  verify("in-memory after parallel compaction");
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  verify("after reopen");
}

// The last route has no upper bound: a tombstone whose clipped coverage
// reaches it must be a prefix fragment, and the key just past the tombstone
// end stays visible after reopen.
TEST(EpochNewPathTest, TombstoneCoveringOpenEndedLastRouteSurvivesReopen) {
  const std::string path = TestPath("open_ended_last_route");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Put(WriteOptions(), "\xff\xff\xff\xff", "beyond"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'),
                            std::string("\xff\xff\xff", 3)));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "tail-" + std::to_string(i), "t"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  std::string value;
  for (int i = 0; i < 4; ++i) {
    EXPECT_TRUE(db->Get(ReadOptions(),
                        std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                        &value)
                    .IsNotFound());
  }
  ASSERT_OK(db->Get(ReadOptions(), "\xff\xff\xff\xff", &value));
  EXPECT_EQ(value, "beyond");
}

// The first route has no lower bound: a tombstone starting at the empty key
// must clip to a suffix fragment and stay effective after reopen.
TEST(EpochNewPathTest, TombstoneCoveringOpenLowerFirstRouteSurvivesReopen) {
  const std::string path = TestPath("open_lower_first_route");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  // Routes 0 and 1 (splits at 0x40/0x80); the endpoint is exclusive.
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'), std::string(1, '\x80')));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "mid-" + std::to_string(i), "m"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  std::string value;
  for (int i : {0, 1}) {
    EXPECT_TRUE(db->Get(ReadOptions(),
                        std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                        &value)
                    .IsNotFound());
  }
  for (int i : {2, 3}) {
    ASSERT_OK(db->Get(ReadOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      &value));
    EXPECT_EQ(value, "old");
  }
}

// Several tombstones over disjoint route sets, with a newer point write in
// between, arbitrate by sequence after reopen.
TEST(EpochNewPathTest, MultipleRangeTombstonesAcrossRoutesSurviveReopen) {
  const std::string path = TestPath("multiple_tombstones");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'), std::string(1, '\x80')));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x41", 1) + "b", "newer"));
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x80'),
                            std::string("\xff\xff\xff", 3)));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "sep-" + std::to_string(i), "s"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  std::string value;
  EXPECT_TRUE(db->Get(ReadOptions(), std::string("\x01", 1) + "cov", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), std::string("\x41", 1) + "cov", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), std::string("\x41", 1) + "b", &value));
  EXPECT_EQ(value, "newer");
  EXPECT_TRUE(db->Get(ReadOptions(), std::string("\x81", 1) + "cov", &value).IsNotFound());
  EXPECT_TRUE(db->Get(ReadOptions(), std::string("\xc1", 1) + "cov", &value).IsNotFound());
}

// A single-route tombstone (no open-ended boundary involved) must survive
// reopen for exactly its route.
TEST(EpochNewPathTest, SingleRouteTombstoneSurvivesReopen) {
  const std::string path = TestPath("single_route_tombstone");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x41", 1) + "a", "1"));
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x41", 1) + "z", "2"));
  ASSERT_OK(db->Put(WriteOptions(), std::string("\x81", 1) + "a", "3"));
  ASSERT_OK(db->Flush(FlushOptions()));
  // Interior of route 1 only (split bytes 0x40/0x80).
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string("\x41", 1) + "b",
                            std::string("\x41", 1) + "y"));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "one-" + std::to_string(i), "o"));
    ASSERT_OK(db->Flush(FlushOptions()));
  }
  ASSERT_OK(engine->WaitForCompactionDrain(20000));
  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), std::string("\x41", 1) + "a", &value));
  EXPECT_EQ(value, "1");
  EXPECT_TRUE(db->Get(ReadOptions(), std::string("\x41", 1) + "m", &value).IsNotFound());
  ASSERT_OK(db->Get(ReadOptions(), std::string("\x41", 1) + "z", &value));
  EXPECT_EQ(value, "2");
  ASSERT_OK(db->Get(ReadOptions(), std::string("\x81", 1) + "a", &value));
  EXPECT_EQ(value, "3");
}

// Tombstone effectiveness is idempotent across repeated compaction/reopen
// cycles, and newer writes after a reopen stay visible.
TEST(EpochNewPathTest, RangeTombstoneIdempotentAcrossRepeatedReopen) {
  const std::string path = TestPath("tombstone_repeated_reopen");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 64 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(db->Put(WriteOptions(),
                      std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                      "old"));
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                            std::string(1, '\x00'), std::string(1, '\xff')));
  ASSERT_OK(db->Flush(FlushOptions()));
  for (int cycle = 0; cycle < 2; ++cycle) {
    db.reset();
    options.create_if_missing = false;
    ASSERT_OK(OpenEpochDB(options, path, &raw));
    db.reset(raw);
    auto* engine = EpochImpl(db.get())->epoch_engine();
    ASSERT_NE(engine, nullptr);
    std::string value;
    for (int i = 0; i < 4; ++i) {
      EXPECT_TRUE(db->Get(ReadOptions(),
                          std::string(1, static_cast<char>(i * 64 + 1)) + "cov",
                          &value)
                      .IsNotFound());
    }
    ASSERT_OK(db->Put(WriteOptions(), "cycle-" + std::to_string(cycle), "c"));
    ASSERT_OK(db->Flush(FlushOptions()));
    ASSERT_OK(engine->WaitForCompactionDrain(20000));
    ASSERT_OK(db->Get(ReadOptions(), "cycle-" + std::to_string(cycle), &value));
    EXPECT_EQ(value, "c");
  }
}

// ---------------------------------------------------------------------------
// Real-DB range query / iterator / range-tombstone verification.
//
// These tests drive an on-disk DB through Put/Delete/DeleteRange/Flush and
// compaction drains, then check every read surface (forward and reverse
// iteration, bounded scans, Seek/SeekForPrev, point Get, MultiGet, snapshots)
// against an in-memory model ordered by the DB's own comparator. Both the
// bytewise comparator and the GaussDB-like structured comparator (with the
// route router) are exercised; the latter also asserts that no synthetic route
// boundary ever reached the CF comparator.

struct RangeModelCmp {
  const Comparator* cmp = nullptr;
  bool operator()(const std::string& a, const std::string& b) const {
    return cmp->Compare(Slice(a), Slice(b)) < 0;
  }
};
using RangeModel = std::map<std::string, std::string, RangeModelCmp>;

std::vector<std::pair<std::string, std::string>> ModelRange(
    const RangeModel& model, const Comparator* cmp, const std::string* lower,
    const std::string* upper) {
  std::vector<std::pair<std::string, std::string>> out;
  for (const auto& entry : model) {
    if (lower != nullptr && cmp->Compare(entry.first, Slice(*lower)) < 0) {
      continue;
    }
    if (upper != nullptr && cmp->Compare(entry.first, Slice(*upper)) >= 0) {
      continue;
    }
    out.emplace_back(entry.first, entry.second);
  }
  return out;
}

void VerifyRangeReadSurfaces(DB* db, ColumnFamilyHandle* cf,
                             const Comparator* cmp, const RangeModel& model,
                             const std::vector<std::string>& keys,
                             const ReadOptions& ro, const char* phase) {
  SCOPED_TRACE(std::string(phase));
  const auto all = ModelRange(model, cmp, nullptr, nullptr);
  // Full forward iteration.
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ro, cf));
    size_t i = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++i) {
      ASSERT_LT(i, all.size());
      EXPECT_EQ(it->key().ToString(), all[i].first);
      EXPECT_EQ(it->value().ToString(), all[i].second);
    }
    ASSERT_OK(it->status());
    EXPECT_EQ(i, all.size());
  }
  // Full reverse iteration.
  {
    std::unique_ptr<Iterator> it(db->NewIterator(ro, cf));
    size_t i = 0;
    for (it->SeekToLast(); it->Valid(); it->Prev(), ++i) {
      ASSERT_LT(i, all.size());
      const auto& expected = all[all.size() - 1 - i];
      EXPECT_EQ(it->key().ToString(), expected.first);
      EXPECT_EQ(it->value().ToString(), expected.second);
    }
    ASSERT_OK(it->status());
    EXPECT_EQ(i, all.size());
  }

  // Bounded scans. Forward honors both bounds; reverse honors the inclusive
  // lower bound (docs/options.h). Bounds include exact keys (tombstone
  // endpoints), keys with an appended byte and single-key windows.
  using Bound = std::pair<std::optional<std::string>, std::optional<std::string>>;
  std::vector<Bound> bounds;
  bounds.emplace_back(std::nullopt, std::nullopt);
  for (size_t i = 0; i < keys.size(); i += 37) {
    std::string lower = keys[i];
    size_t j = (i + keys.size() / 2) % keys.size();
    std::string upper = keys[j];
    if (cmp->Compare(lower, upper) >= 0) std::swap(lower, upper);
    if (cmp->Compare(lower, upper) == 0) continue;
    bounds.emplace_back(std::optional<std::string>(lower), std::nullopt);
    bounds.emplace_back(std::nullopt, std::optional<std::string>(lower));
    bounds.emplace_back(std::optional<std::string>(lower),
                        std::optional<std::string>(upper));
    bounds.emplace_back(std::optional<std::string>(lower + "\x01"),
                        std::nullopt);
    bounds.emplace_back(std::nullopt,
                        std::optional<std::string>(lower + "\x01"));
    bounds.emplace_back(std::optional<std::string>(lower),
                        std::optional<std::string>(lower + "\x01"));
  }
  for (const Bound& bound : bounds) {
    const Slice lower_slice = bound.first ? Slice(*bound.first) : Slice();
    const Slice upper_slice = bound.second ? Slice(*bound.second) : Slice();
    ReadOptions bounded = ro;
    if (bound.first) bounded.iterate_lower_bound = &lower_slice;
    if (bound.second) bounded.iterate_upper_bound = &upper_slice;
    const auto expected = ModelRange(
        model, cmp, bound.first ? &*bound.first : nullptr,
        bound.second ? &*bound.second : nullptr);
    {
      std::unique_ptr<Iterator> it(db->NewIterator(bounded, cf));
      size_t i = 0;
      for (it->SeekToFirst(); it->Valid(); it->Next(), ++i) {
        ASSERT_LT(i, expected.size());
        EXPECT_EQ(it->key().ToString(), expected[i].first);
        EXPECT_EQ(it->value().ToString(), expected[i].second);
      }
      ASSERT_OK(it->status());
      EXPECT_EQ(i, expected.size());
    }
    const auto expected_reverse = ModelRange(
        model, cmp, bound.first ? &*bound.first : nullptr, nullptr);
    ReadOptions reverse_bounded = ro;
    if (bound.first) reverse_bounded.iterate_lower_bound = &lower_slice;
    {
      std::unique_ptr<Iterator> it(db->NewIterator(reverse_bounded, cf));
      size_t i = 0;
      for (it->SeekToLast(); it->Valid(); it->Prev(), ++i) {
        ASSERT_LT(i, expected_reverse.size());
        const auto& expected_entry = expected_reverse[expected_reverse.size() - 1 - i];
        EXPECT_EQ(it->key().ToString(), expected_entry.first);
        EXPECT_EQ(it->value().ToString(), expected_entry.second);
      }
      ASSERT_OK(it->status());
      EXPECT_EQ(i, expected_reverse.size());
    }
  }

  // Seek / SeekForPrev against the model, then step both directions.
  for (size_t i = 0; i < keys.size(); i += 29) {
    const std::string target = keys[i];
    {
      std::unique_ptr<Iterator> it(db->NewIterator(ro, cf));
      it->Seek(target);
      const auto ge = ModelRange(model, cmp, &target, nullptr);
      if (ge.empty()) {
        EXPECT_FALSE(it->Valid()) << "seek " << target;
      } else {
        ASSERT_TRUE(it->Valid()) << "seek " << target;
        EXPECT_EQ(it->key().ToString(), ge[0].first) << "seek " << target;
        for (size_t n = 1; n <= 3 && n < ge.size(); ++n) {
          it->Next();
          ASSERT_TRUE(it->Valid()) << "seek-next " << target;
          EXPECT_EQ(it->key().ToString(), ge[n].first) << "seek-next " << target;
        }
      }
      ASSERT_OK(it->status());
    }
    {
      std::unique_ptr<Iterator> it(db->NewIterator(ro, cf));
      it->SeekForPrev(target);
      bool has_prev = false;
      const std::string* last = nullptr;
      for (const auto& entry : model) {
        if (cmp->Compare(entry.first, target) <= 0) {
          last = &entry.first;
          has_prev = true;
        } else {
          break;
        }
      }
      if (!has_prev) {
        EXPECT_FALSE(it->Valid()) << "seekforprev " << target;
      } else {
        ASSERT_TRUE(it->Valid()) << "seekforprev " << target;
        EXPECT_EQ(it->key().ToString(), *last) << "seekforprev " << target;
        it->Prev();
        (void)it->Valid();
      }
      ASSERT_OK(it->status());
    }
  }

  // Point reads and MultiGet.
  for (const std::string& key : keys) {
    std::string value;
    const Status s = db->Get(ro, cf, key, &value);
    const auto entry = model.find(key);
    if (entry == model.end()) {
      EXPECT_TRUE(s.IsNotFound()) << "get " << key;
    } else {
      ASSERT_OK(s) << "get " << key;
      EXPECT_EQ(value, entry->second) << "get " << key;
    }
  }
  {
    std::vector<Slice> slices;
    slices.reserve(keys.size());
    for (const std::string& key : keys) slices.emplace_back(key);
    std::vector<std::string> values(keys.size());
    const std::vector<ColumnFamilyHandle*> cfs(keys.size(), cf);
    const std::vector<Status> statuses =
        db->MultiGet(ro, cfs, slices, &values);
    ASSERT_EQ(statuses.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
      const auto entry = model.find(keys[i]);
      if (entry == model.end()) {
        EXPECT_TRUE(statuses[i].IsNotFound()) << "multiget " << keys[i];
      } else {
        ASSERT_OK(statuses[i]) << "multiget " << keys[i];
        EXPECT_EQ(values[i], entry->second) << "multiget " << keys[i];
      }
    }
  }
  {
    // Batched MultiGet API. The engine must serve every key through the
    // batch's pinned SuperVersion instead of re-entering the thread-local
    // SuperVersion cache (P1 regression: debug kSVInUse abort / release
    // sentinel dereference).
    std::vector<Slice> slices;
    slices.reserve(keys.size());
    for (const std::string& key : keys) slices.emplace_back(key);
    std::vector<PinnableSlice> values(keys.size());
    std::vector<Status> statuses(keys.size());
    db->MultiGet(ro, cf, keys.size(), slices.data(), values.data(),
                 statuses.data());
    for (size_t i = 0; i < keys.size(); ++i) {
      const auto entry = model.find(keys[i]);
      if (entry == model.end()) {
        EXPECT_TRUE(statuses[i].IsNotFound()) << "batched multiget " << keys[i];
      } else {
        ASSERT_OK(statuses[i]) << "batched multiget " << keys[i];
        EXPECT_EQ(values[i].ToString(), entry->second)
            << "batched multiget " << keys[i];
      }
    }
  }
}

void ApplyRandomRangeOps(DB* db, ColumnFamilyHandle* cf,
                         epoch::EpochEngine* engine,
                         const Comparator* cmp, RangeModel* model,
                         const std::vector<std::string>& keys,
                         const std::vector<std::string>& range_candidates,
                         std::mt19937* rng, int steps, const char* tag) {
  SCOPED_TRACE(std::string(tag));
  for (int step = 0; step < steps; ++step) {
    const uint32_t op = (*rng)() % 100;
    if (op < 50) {
      const std::string& key = keys[(*rng)() % keys.size()];
      const std::string value = "v-" + std::to_string(step);
      ASSERT_OK(db->Put(WriteOptions(), cf, key, value));
      (*model)[key] = value;
    } else if (op < 65) {
      const std::string& key = keys[(*rng)() % keys.size()];
      ASSERT_OK(db->Delete(WriteOptions(), cf, key));
      model->erase(key);
    } else if (op < 88) {
      std::string lower =
          range_candidates[(*rng)() % range_candidates.size()];
      std::string upper =
          range_candidates[(*rng)() % range_candidates.size()];
      if (cmp->Compare(lower, upper) > 0) std::swap(lower, upper);
      if (cmp->Compare(lower, upper) == 0) continue;
      ASSERT_OK(db->DeleteRange(WriteOptions(), cf, lower, upper));
      auto begin = model->lower_bound(lower);
      while (begin != model->end() && cmp->Compare(begin->first, upper) < 0) {
        begin = model->erase(begin);
      }
    } else {
      ASSERT_OK(db->Flush(FlushOptions(), cf));
    }
    if (step % 41 == 40) {
      ASSERT_OK(db->Flush(FlushOptions(), cf));
    }
    if (step % 311 == 310 && engine != nullptr) {
      ASSERT_OK(engine->WaitForCompactionDrain(30000));
    }
  }
  ASSERT_OK(db->Flush(FlushOptions(), cf));
  if (engine != nullptr) {
    ASSERT_OK(engine->WaitForCompactionDrain(30000));
  }
}

// Randomized Put/Delete/DeleteRange/Flush on a real on-disk DB, checking
// every read surface after each phase including a snapshot pinned before the
// tombstones were written.
TEST(EpochNewPathTest, RealDbRangeReadDifferentialWithTombstones) {
  const std::string path = TestPath("range_read_differential");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.epoch_slab_options.target_file_size = 32 << 10;
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  const Comparator* cmp = BytewiseComparator();

  std::vector<std::string> keys;
  for (int i = 0; i < 256; ++i) {
    keys.push_back(std::string(1, static_cast<char>(i)) + "-key");
  }
  RangeModel model((RangeModelCmp{cmp}));
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i % 2 == 0) {
      const std::string value = "seed-" + std::to_string(i);
      ASSERT_OK(db->Put(WriteOptions(), keys[i], value));
      model[keys[i]] = value;
    }
  }
  ASSERT_OK(db->Flush(FlushOptions()));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));

  const Snapshot* snap = db->GetSnapshot();
  const RangeModel snap_model = model;

  std::mt19937 rng(0x5eed);
  ApplyRandomRangeOps(db.get(), db->DefaultColumnFamily(), engine, cmp, &model,
                      keys, keys, &rng, 1500, "random phase 1");
  VerifyRangeReadSurfaces(db.get(), db->DefaultColumnFamily(), cmp, model, keys,
                          ReadOptions(), "phase 1 current");
  {
    ReadOptions snap_ro;
    snap_ro.snapshot = snap;
    VerifyRangeReadSurfaces(db.get(), db->DefaultColumnFamily(), cmp,
                            snap_model, keys, snap_ro, "phase 1 snapshot");
  }
  db->ReleaseSnapshot(snap);

  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  VerifyRangeReadSurfaces(db.get(), db->DefaultColumnFamily(), cmp, model, keys,
                          ReadOptions(), "after reopen");
  ApplyRandomRangeOps(db.get(), db->DefaultColumnFamily(), engine, cmp, &model,
                      keys, keys, &rng, 1200, "random phase 2");
  VerifyRangeReadSurfaces(db.get(), db->DefaultColumnFamily(), cmp, model, keys,
                          ReadOptions(), "phase 2 current");

  db.reset();
  options.create_if_missing = false;
  ASSERT_OK(OpenEpochDB(options, path, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  VerifyRangeReadSurfaces(db.get(), db->DefaultColumnFamily(), cmp, model, keys,
                          ReadOptions(), "final reopen");
}

// Same differential on the GaussDB gate (structured comparator + router):
// range tombstones, iterators and range queries must stay correct and no
// synthetic route boundary may ever reach the packed-key comparator.
TEST(EpochNewPathTest, GaussdbGateStrictRangeReadDifferential) {
  const std::string path = TestPath("gaussdb_strict_range_differential");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  const Comparator* cmp = IndexTupleLikeComparator::Get();
  IndexTupleLikeComparator::ResetViolations();

  const uint32_t db_ids[] = {0, 17, 63, 64, 127, 128, 191, 192, 255};
  std::vector<std::string> keys;
  for (uint32_t db_id : db_ids) {
    for (uint32_t table_id : {7u, 8u}) {
      for (int row = 0; row < 6; ++row) {
        keys.push_back(
            GaussdbIndexKey(db_id, table_id, "row-" + std::to_string(row)));
      }
    }
  }
  // Ranges stay inside one table: the GaussDB contract never crosses a
  // (db_id, table_id) boundary, and the engine rejects such ranges now (O1).
  std::vector<std::string> range_candidates;
  range_candidates.push_back(GaussdbIndexKey(17, 7, ""));
  for (int row = 0; row <= 6; ++row) {
    range_candidates.push_back(
        GaussdbIndexKey(17, 7, "row-" + std::to_string(row)));
  }
  RangeModel model((RangeModelCmp{cmp}));
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i % 3 != 2) {
      const std::string value = "seed-" + std::to_string(i);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], keys[i], value));
      model[keys[i]] = value;
    }
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));

  std::mt19937 rng(0x6a55);
  ApplyRandomRangeOps(db.get(), handles[1], engine, cmp, &model, keys,
                      range_candidates, &rng, 1500, "strict phase 1");
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "strict phase 1");
  // T1: same-table bounded scans above must have taken the route-local
  // merge at least once, and the model diff proves the pruned result is
  // identical to the full merge.
  EXPECT_GT(engine->GetMetrics().route_local_iter, 0U);
  // P4: the bounded scans above are narrow windows inside one table while
  // their route owns files for other keys, so bound pruning must have
  // dropped at least one physical file; VerifyRangeReadSurfaces proves the
  // dropped files were irrelevant to the in-window result.
  EXPECT_GT(engine->GetMetrics().route_local_pruned_files, 0U)
      << "route-local bound pruning never dropped a file";
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "strict after reopen");
  ApplyRandomRangeOps(db.get(), handles[1], engine, cmp, &model, keys,
                      range_candidates, &rng, 1000, "strict phase 2");
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "strict phase 2");
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// ---------------------------------------------------------------------------
// O1 range-op contract on the GaussDB gate (docs/epoch_gaussdb_route_design.md
// section 4). DWS expresses a range over the packed [db_id][rel_id] metadata
// prefix, so its legal ranges rarely carry byte-identical route keys:
//   * [P(rel), P(rel+1))    deletes one whole relation (DDL / truncate),
//   * [P(db,0), P(db+1,0))  deletes every relation of one database.
// Both are accepted (the contract is advisory by default), served by the
// generic cross-route fallback, and must touch exactly the target key space.
// Empty bounds are rejected before the CF comparator (GaussDB's packed index
// comparator is undefined for keys shorter than its metadata prefix) can see
// them.
TEST(EpochNewPathTest, GaussdbPackedRangeBoundariesFallBackNotReject) {
  const std::string path = TestPath("gaussdb_packed_range_fallback");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 5;  // 256 bottom routes
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  IndexTupleLikeComparator::ResetViolations();
  const epoch::PartitionMap& map = engine->partition_map();

  // Tails behind the 8-byte metadata prefix, including the meta-only key (no
  // attribute tail at all) and a maximum-byte payload; a tail must never be
  // able to overturn the metadata order.
  const std::vector<std::string> tails = {
      std::string(), std::string("\x00", 1) + "row-0",
      std::string("\x01", 1) + std::string(24, '\xff'),
      std::string("\x02", 1)};
  const uint32_t kDb = 3;
  const uint32_t kRelA = 9, kRelB = 10, kRelC = 11;
  const int kPerRelation = static_cast<int>(tails.size());
  auto LiveCount = [&](uint32_t db_id, uint32_t rel_id) {
    int live = 0;
    for (const auto& tail : tails) {
      const std::string key = GaussdbIndexKey(db_id, rel_id, tail);
      std::string value;
      if (db->Get(ReadOptions(), handles[1], key, &value).ok()) {
        ++live;
      }
    }
    return live;
  };
  for (uint32_t rel : {kRelA, kRelB, kRelC}) {
    for (size_t t = 0; t < tails.size(); ++t) {
      ASSERT_OK(db->Put(WriteOptions(), handles[1],
                        GaussdbIndexKey(kDb, rel, tails[t]),
                        "v-" + std::to_string(rel) + "-" + std::to_string(t)));
    }
  }
  for (size_t t = 0; t < tails.size(); ++t) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1],
                      GaussdbIndexKey(kDb + 1, kRelA, tails[t]),
                      "w-" + std::to_string(t)));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  ASSERT_EQ(engine->GetMetrics().range_contract_fallback, 0U);
  EXPECT_EQ(LiveCount(kDb, kRelA), kPerRelation);
  EXPECT_EQ(LiveCount(kDb + 1, kRelA), kPerRelation);

  // Whole relation: one runtime route, but the route keys differ, so O1
  // degrades to the fallback instead of rejecting the write.
  const std::string rel_begin = GaussdbIndexKey(kDb, kRelA, "");
  const std::string rel_end = GaussdbIndexKey(kDb, kRelB, "");
  ASSERT_EQ(map.AssignBottom(Slice(rel_begin)),
            map.AssignBottom(Slice(rel_end)))
      << "whole-relation range is expected to stay inside one route";
  const Status rel_status =
      db->DeleteRange(WriteOptions(), handles[1], rel_begin, rel_end);
  EXPECT_OK(rel_status) << rel_status.ToString();
  EXPECT_EQ(LiveCount(kDb, kRelA), 0);
  EXPECT_EQ(LiveCount(kDb, kRelB), kPerRelation);
  EXPECT_EQ(LiveCount(kDb, kRelC), kPerRelation);
  EXPECT_EQ(LiveCount(kDb + 1, kRelA), kPerRelation);
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 1U);
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  EXPECT_EQ(LiveCount(kDb, kRelA), 0);
  EXPECT_EQ(LiveCount(kDb, kRelB), kPerRelation);

  // Whole database: this one really spans routes, so it also exercises the
  // generic multi-route path end to end.
  const std::string db_begin = GaussdbIndexKey(kDb, 0, "");
  const std::string db_end = GaussdbIndexKey(kDb + 1, 0, "");
  ASSERT_NE(map.AssignBottom(Slice(db_begin)), map.AssignBottom(Slice(db_end)))
      << "whole-database range is expected to span routes";
  const Status db_status =
      db->DeleteRange(WriteOptions(), handles[1], db_begin, db_end);
  EXPECT_OK(db_status) << db_status.ToString();
  EXPECT_EQ(LiveCount(kDb, kRelA), 0);
  EXPECT_EQ(LiveCount(kDb, kRelB), 0);
  EXPECT_EQ(LiveCount(kDb, kRelC), 0);
  EXPECT_EQ(LiveCount(kDb + 1, kRelA), kPerRelation);  // other db untouched
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 2U);
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  EXPECT_EQ(LiveCount(kDb + 1, kRelA), kPerRelation);

  // Degenerate bounds are rejected comparator free and are not counted as
  // contract fallbacks.
  const uint64_t violations = IndexTupleLikeComparator::Violations().load();
  const Status empty_begin =
      db->DeleteRange(WriteOptions(), handles[1], Slice(), db_end);
  EXPECT_TRUE(empty_begin.IsInvalidArgument()) << empty_begin.ToString();
  const Status empty_end =
      db->DeleteRange(WriteOptions(), handles[1], db_begin, Slice());
  EXPECT_TRUE(empty_end.IsInvalidArgument()) << empty_end.ToString();
  const Status empty_both =
      db->DeleteRange(WriteOptions(), handles[1], Slice(), Slice());
  EXPECT_TRUE(empty_both.IsInvalidArgument()) << empty_both.ToString();
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), violations);
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 2U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  // The range tombstones survive flush, compaction and reopen.
  options.create_if_missing = false;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(LiveCount(kDb, kRelA), 0);
  EXPECT_EQ(LiveCount(kDb, kRelB), 0);
  EXPECT_EQ(LiveCount(kDb, kRelC), 0);
  EXPECT_EQ(LiveCount(kDb + 1, kRelA), kPerRelation);
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 0U)
      << "the counter is per open instance";
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), violations);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// The packed whole-relation shape DWS sends for truncate / DDL
// (KVStore::TxnDeleteRange<KV_INDEX> with IndexMetaBinpacker::PackRange(
// RelFileNode): [P(rel), P(rel)+1), upper = immediate bytewise successor of
// the 8-byte metadata prefix, the 2026-09-23 field bounds were ...05DB/...05DC)
// must stay single-route: no contract fallback, route-local bounded scan, and
// the tombstone attributed to exactly one route across flush and reopen.
TEST(EpochNewPathTest, GaussdbWholeRelationPackedRangeStaysSingleRoute) {
  const std::string path = TestPath("gaussdb_whole_relation_successor");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 5;  // 256 bottom routes
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  IndexTupleLikeComparator::ResetViolations();
  const epoch::PartitionMap& map = engine->partition_map();

  const uint32_t kDb = 3;
  const uint32_t kRel = 9;
  const std::vector<std::string> tails = {
      std::string(), "row-0", "row-1", std::string("\xff\xff", 2)};
  auto Key = [&](uint32_t db_id, uint32_t rel_id, const std::string& tail) {
    return GaussdbIndexKey(db_id, rel_id, tail);
  };
  auto LiveCount = [&](uint32_t db_id, uint32_t rel_id) {
    int live = 0;
    for (const auto& tail : tails) {
      std::string value;
      if (db->Get(ReadOptions(), handles[1], Key(db_id, rel_id, tail), &value)
              .ok()) {
        ++live;
      }
    }
    return live;
  };
  for (const auto& tail : tails) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], Key(kDb, kRel, tail),
                      "v-" + tail));
  }
  ASSERT_OK(db->Put(WriteOptions(), handles[1], Key(kDb, kRel + 1, "row-0"),
                    "next-relation"));
  ASSERT_OK(db->Put(WriteOptions(), handles[1], Key(kDb + 1, kRel, "row-0"),
                    "next-db"));
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  ASSERT_EQ(engine->GetMetrics().range_contract_fallback, 0U);

  const std::string begin = Key(kDb, kRel, "");
  const std::string end = ImmediateSuccessor(begin);
  ASSERT_EQ(begin.size(), 8U);
  ASSERT_EQ(end.size(), 8U);
  uint64_t route = 0;
  ASSERT_TRUE(map.SingleRouteRange(Slice(begin), Slice(end), &route));
  EXPECT_EQ(route, map.AssignBottom(Slice(begin)));

  // A bounded scan over [P, P+1) must use the route-local merge instead of
  // the full-history fallback (range evidence stays complete because O2/O3
  // attribute the packed range to the same single route).
  const epoch::EpochEngineMetrics before_scan = engine->GetMetrics();
  size_t scanned = 0;
  {
    const Slice begin_slice(begin);
    const Slice end_slice(end);
    ReadOptions ro;
    ro.iterate_lower_bound = &begin_slice;
    ro.iterate_upper_bound = &end_slice;
    std::unique_ptr<Iterator> it(db->NewIterator(ro, handles[1]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      EXPECT_GE(it->key().compare(Slice(begin)), 0);
      EXPECT_LT(it->key().compare(Slice(end)), 0);
      ++scanned;
    }
    ASSERT_TRUE(it->status().ok()) << it->status().ToString();
  }
  EXPECT_EQ(scanned, tails.size());
  EXPECT_GT(engine->GetMetrics().route_local_iter - before_scan.route_local_iter,
            0U)
      << "whole-relation scan must stay single-route";

  // Truncate: served as one route, not as a contract fallback.
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1], begin, end));
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 0U);
  EXPECT_EQ(LiveCount(kDb, kRel), 0);
  EXPECT_EQ(LiveCount(kDb, kRel + 1), 1);
  EXPECT_EQ(LiveCount(kDb + 1, kRel), 1);

  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  EXPECT_EQ(LiveCount(kDb, kRel), 0);
  EXPECT_EQ(LiveCount(kDb, kRel + 1), 1);
  EXPECT_EQ(LiveCount(kDb + 1, kRel), 1);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  // The single-route tombstone survives reopen with range evidence intact.
  options.create_if_missing = false;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_EQ(LiveCount(kDb, kRel), 0);
  EXPECT_EQ(LiveCount(kDb, kRel + 1), 1);
  EXPECT_EQ(LiveCount(kDb + 1, kRel), 1);
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 0U);
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// The contract stays available as an opt-in fail-fast switch: the ranges the
// default serves through the fallback are rejected once
// EpochSlabOptions::strict_gaussdb_range_contract is set, while ranges whose
// endpoints share the metadata prefix keep working. Both the DB::DeleteRange
// funnel and the WriteBatch funnel are covered, and a strict rejection is
// still counted so a refused write is observable.
TEST(EpochNewPathTest, GaussdbRangeContractStrictModeRejectsCrossRoute) {
  const std::string path = TestPath("gaussdb_strict_range_contract");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 5;
  options.epoch_slab_options.strict_gaussdb_range_contract = true;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  IndexTupleLikeComparator::ResetViolations();

  // Same metadata prefix: still a single-route range.
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1],
                            GaussdbIndexKey(5, 1, "row-2"),
                            GaussdbIndexKey(5, 1, "row-5")));
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 0U);

  // The packed whole-relation shape [P, P+1) (DWS KVPack::PackRange) is
  // single-route by construction: accepted even under the strict contract.
  const std::string whole_begin = GaussdbIndexKey(5, 1, "");
  const std::string whole_end = ImmediateSuccessor(whole_begin);
  ASSERT_EQ(whole_end.size(), 8U);
  ASSERT_OK(
      db->DeleteRange(WriteOptions(), handles[1], whole_begin, whole_end));
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 0U);

  const std::string rel_begin = GaussdbIndexKey(5, 1, "");
  const std::string rel_end = GaussdbIndexKey(5, 2, "");
  const Status rel_status =
      db->DeleteRange(WriteOptions(), handles[1], rel_begin, rel_end);
  EXPECT_TRUE(rel_status.IsInvalidArgument()) << rel_status.ToString();
  EXPECT_NE(rel_status.ToString().find("range op crosses"),
            std::string::npos);
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 1U);

  // The batch funnel rejects the same record and counts it exactly once.
  WriteBatch batch;
  ASSERT_OK(batch.DeleteRange(handles[1], rel_begin, rel_end));
  const Status batch_status = db->Write(WriteOptions(), &batch);
  EXPECT_TRUE(batch_status.IsInvalidArgument()) << batch_status.ToString();
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 2U);

  // Empty bounds are rejected regardless of the switch and never counted.
  const uint64_t violations = IndexTupleLikeComparator::Violations().load();
  const Status empty_bounds =
      db->DeleteRange(WriteOptions(), handles[1], Slice(),
                      GaussdbIndexKey(5, 1, "row-9"));
  EXPECT_TRUE(empty_bounds.IsInvalidArgument()) << empty_bounds.ToString();
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 2U);
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), violations);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// Table-hash routing (docs/epoch_gaussdb_single_table_read_design.md
// section 4): every key of a table maps to one route, tables spread across
// the routes, and the persisted config keeps the legacy ordered mode
// byte-identical.
TEST(EpochNewPathTest, RouteRouterGaussdbTableHashSpreadsTables) {
  auto hash_router = std::make_shared<const TableHashRouteRouter>();
  ASSERT_NE(hash_router, nullptr);
  EXPECT_TRUE(hash_router->overrides_route_assignment());
  EXPECT_TRUE(hash_router->range_ops_are_single_route());

  const uint64_t kRoutes = 64;
  const uint32_t kTables = 1024;
  std::vector<uint64_t> per_route(kRoutes, 0);
  for (uint32_t t = 0; t < kTables; ++t) {
    const std::string key_a = GaussdbIndexKey(3, t, "row-a");
    const std::string key_b = GaussdbIndexKey(3, t, "row-b");
    const uint64_t route_a =
        hash_router->AssignRoute(Slice(key_a), kRoutes);
    const uint64_t route_b =
        hash_router->AssignRoute(Slice(key_b), kRoutes);
    EXPECT_EQ(route_a, route_b) << "table " << t << " scattered";
    EXPECT_LT(route_a, kRoutes);
    per_route[route_a]++;
  }
  const double mean = static_cast<double>(kTables) / kRoutes;
  const uint64_t used =
      std::count_if(per_route.begin(), per_route.end(),
                    [](uint64_t c) { return c > 0; });
  EXPECT_GT(used, kRoutes - 8);  // virtually every route serves tables
  for (uint64_t count : per_route) {
    EXPECT_LT(count, mean * 3.0);  // no route gets a cluster of tables
  }

  auto ordered_router = NewGaussdbRouteRouter();
  ASSERT_NE(ordered_router, nullptr);
  EXPECT_FALSE(ordered_router->overrides_route_assignment());
  EXPECT_EQ(ordered_router->AssignRoute(Slice(GaussdbIndexKey(0, 0, "x")),
                                        kRoutes),
            EpochRouteRouter::kNoRouteOverride);
  std::string hash_config;
  std::string ordered_config;
  hash_router->EncodeConfig(&hash_config);
  ordered_router->EncodeConfig(&ordered_config);
  EXPECT_NE(hash_config, ordered_config);
}

// Table-hash routing (docs/epoch_gaussdb_single_table_read_design.md
// section 4.2): a cross-table range is no longer rejected either; the hash
// fallback stores the unclipped tombstone on every route, and the delete must
// still remove exactly the keys inside [begin, end).
TEST(EpochNewPathTest, GaussdbTableHashCrossTableRangeFallbackIsExact) {
  const std::string path = TestPath("gaussdb_table_hash_range_fallback");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 3;  // 16 bottom routes
  options.epoch_slab_options.path_assignment_mode = PathAssignmentMode::kHash;
  options.epoch_slab_options.route_router =
      std::make_shared<const TableHashRouteRouter>();
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  const Comparator* cmp = IndexTupleLikeComparator::Get();
  IndexTupleLikeComparator::ResetViolations();

  std::vector<std::string> keys;
  for (uint32_t db_id : {0u, 1u}) {
    for (uint32_t table_id : {0u, 1u}) {
      for (int row = 0; row < 8; ++row) {
        keys.push_back(
            GaussdbIndexKey(db_id, table_id, "row-" + std::to_string(row)));
      }
    }
  }
  for (const auto& key : keys) {
    ASSERT_OK(db->Put(WriteOptions(), handles[1], key, "v-" + key));
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  ASSERT_EQ(engine->GetMetrics().range_contract_fallback, 0U);

  // The range crosses a (db_id, table_id) boundary: exactly the keys the
  // comparator places in [begin, end) must disappear.
  const std::string begin = GaussdbIndexKey(0, 0, "row-2");
  const std::string end = GaussdbIndexKey(0, 1, "row-5");
  std::set<std::string> expected_deleted;
  for (const auto& key : keys) {
    if (cmp->Compare(key, begin) >= 0 && cmp->Compare(key, end) < 0) {
      expected_deleted.insert(key);
    }
  }
  EXPECT_FALSE(expected_deleted.empty());
  const Status status = db->DeleteRange(WriteOptions(), handles[1], begin, end);
  EXPECT_OK(status) << status.ToString();
  EXPECT_EQ(engine->GetMetrics().range_contract_fallback, 1U);
  for (const auto& key : keys) {
    std::string value;
    const Status get = db->Get(ReadOptions(), handles[1], key, &value);
    if (expected_deleted.count(key) != 0) {
      EXPECT_TRUE(get.IsNotFound()) << key << ": " << get.ToString();
    } else {
      EXPECT_OK(get) << key << ": " << get.ToString();
    }
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  for (const auto& key : keys) {
    std::string value;
    const Status get = db->Get(ReadOptions(), handles[1], key, &value);
    if (expected_deleted.count(key) != 0) {
      EXPECT_TRUE(get.IsNotFound()) << key << ": " << get.ToString();
    } else {
      EXPECT_OK(get) << key << ": " << get.ToString();
    }
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  for (const auto& key : keys) {
    std::string value;
    const Status get = db->Get(ReadOptions(), handles[1], key, &value);
    if (expected_deleted.count(key) != 0) {
      EXPECT_TRUE(get.IsNotFound()) << key << ": " << get.ToString();
    } else {
      EXPECT_OK(get) << key << ": " << get.ToString();
    }
  }
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

// End-to-end table-hash route mode on the GaussDB index-CF gate: writes and
// reads work, range operations inside one table succeed, cross-table range
// operations are rejected when the deployment opts into the strict contract
// (O1; the default serves them through the cross-route fallback, see
// GaussdbTableHashCrossTableRangeFallbackIsExact), route sets survive reopen,
// and switching the router mode fails the persisted-config validation.
TEST(EpochNewPathTest, GaussdbTableHashRouterGateServesAndSpreads) {
  const std::string path = TestPath("gaussdb_table_hash_gate");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 3;  // 16 bottom routes
  options.epoch_slab_options.path_assignment_mode = PathAssignmentMode::kHash;
  options.epoch_slab_options.route_router =
      std::make_shared<const TableHashRouteRouter>();
  // Fail-fast mode: a cross-table range must be refused here instead of being
  // served by the generic fallback.
  options.epoch_slab_options.strict_gaussdb_range_contract = true;
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  EXPECT_TRUE(engine->partition_map().route_assignment_overridden());

  std::map<std::string, std::string> expected;
  std::set<uint64_t> table_routes;
  for (uint32_t d = 0; d < 8; ++d) {
    for (uint32_t t = 0; t < 2; ++t) {
      uint64_t table_route = 0;
      for (uint32_t row = 0; row < 8; ++row) {
        const std::string key =
            GaussdbIndexKey(d, t, "row-" + std::to_string(row));
        const std::string value =
            "v-" + std::to_string(d) + "-" + std::to_string(t) + "-" +
            std::to_string(row);
        ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
        expected[key] = value;
        const uint64_t route =
            engine->partition_map().AssignStableRoute(Slice(key));
        if (row == 0) {
          table_route = route;
        } else {
          ASSERT_EQ(route, table_route)
              << "table (" << d << "," << t << ") scattered";
        }
      }
      table_routes.insert(table_route);
    }
  }
  EXPECT_GT(table_routes.size(), 5U);
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  EXPECT_TRUE(engine->TEST_CoordinatorIdle());
  for (const auto& entry : expected) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &value));
    EXPECT_EQ(value, entry.second);
  }

  // Same-table range delete is accepted and applied.
  ASSERT_OK(db->DeleteRange(WriteOptions(), handles[1],
                            GaussdbIndexKey(3, 1, "row-2"),
                            GaussdbIndexKey(3, 1, "row-5")));
  // Cross-table range delete violates the GaussDB contract and is rejected.
  const Status cross =
      db->DeleteRange(WriteOptions(), handles[1], GaussdbIndexKey(3, 0, "row-0"),
                      GaussdbIndexKey(3, 1, "row-5"));
  EXPECT_TRUE(cross.IsInvalidArgument()) << cross.ToString();
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  for (uint32_t row = 2; row < 5; ++row) {
    const std::string deleted_key =
        GaussdbIndexKey(3, 1, "row-" + std::to_string(row));
    std::string value;
    EXPECT_TRUE(
        db->Get(ReadOptions(), handles[1], deleted_key, &value).IsNotFound());
    expected.erase(deleted_key);
  }
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), handles[1], GaussdbIndexKey(3, 1, "row-5"),
                    &value));
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  // Same router identity reopens and keeps the route assignment.
  options.create_if_missing = false;
  raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  EXPECT_TRUE(engine->partition_map().route_assignment_overridden());
  std::set<uint64_t> reopened_routes;
  for (uint32_t d = 0; d < 8; ++d) {
    for (uint32_t t = 0; t < 2; ++t) {
      const std::string key = GaussdbIndexKey(d, t, "row-0");
      reopened_routes.insert(
          engine->partition_map().AssignStableRoute(Slice(key)));
    }
  }
  EXPECT_EQ(reopened_routes, table_routes);
  for (const auto& entry : expected) {
    std::string v;
    ASSERT_OK(db->Get(ReadOptions(), handles[1], entry.first, &v));
    EXPECT_EQ(v, entry.second);
  }
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  // Changing the router mode changes the persisted identity: reopen fails.
  Options other = options;
  other.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  std::vector<ColumnFamilyHandle*> bad_handles;
  DB* bad_raw = nullptr;
  ASSERT_NOK(DB::Open(other, path, cf_descs, &bad_handles, &bad_raw));
}

// Differential coverage for the batched point-read route grouping
// (EpochEngine::MultiGet): same-route runs share one resolved route read view
// while every key keeps the single-key semantics. Keys span several ordered
// routes, present/absent/deleted keys are mixed, batches cross the DBImpl
// batch-split boundary, and a snapshot forces the per-key oracle path.
TEST(EpochNewPathTest, GaussdbMultiGetRouteGroupingDifferential) {
  const std::string path = TestPath("gaussdb_multiget_route_grouping");
  Options options = EpochOptions();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 4;  // 64 bottom routes
  options.epoch_slab_options.route_router = NewGaussdbRouteRouter();
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);

  std::map<std::string, std::string> model;
  std::set<uint64_t> routes;
  for (uint32_t db_id = 0; db_id < 64; db_id += 4) {
    for (uint32_t row = 0; row < 8; ++row) {
      const std::string key = GaussdbIndexKey(db_id, /*table_id=*/7,
                                              "row-" + std::to_string(row));
      const std::string value =
          "v-" + std::to_string(db_id) + "-" + std::to_string(row);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], key, value));
      model[key] = value;
    }
    routes.insert(engine->partition_map().AssignStableRoute(
        Slice(GaussdbIndexKey(db_id, 7, "row-0"))));
  }
  EXPECT_GT(routes.size(), 8U);
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));

  std::vector<std::string> keys;
  for (const auto& entry : model) keys.push_back(entry.first);
  // Absent keys interleaved across routes.
  for (uint32_t db_id = 0; db_id < 64; db_id += 4) {
    keys.push_back(GaussdbIndexKey(db_id, 7, "row-100"));
  }

  auto check_batch = [&](const ReadOptions& ro, size_t batch,
                         const std::map<std::string, std::string>& expect) {
    std::vector<PinnableSlice> values(batch);
    std::vector<Status> statuses(batch);
    std::vector<Slice> slices(batch);
    for (size_t start = 0; start < keys.size(); start += batch) {
      const size_t n = std::min(batch, keys.size() - start);
      for (size_t i = 0; i < n; ++i) slices[i] = Slice(keys[start + i]);
      db->MultiGet(ro, handles[1], n, slices.data(), values.data(),
                   statuses.data());
      for (size_t i = 0; i < n; ++i) {
        const std::string& key = keys[start + i];
        const auto entry = expect.find(key);
        if (entry == expect.end()) {
          EXPECT_TRUE(statuses[i].IsNotFound())
              << "batch " << batch << " " << key;
        } else {
          ASSERT_OK(statuses[i]) << "batch " << batch << " " << key;
          EXPECT_EQ(values[i].ToString(), entry->second)
              << "batch " << batch << " " << key;
        }
        values[i].Reset();
      }
    }
  };

  for (size_t batch : {size_t{1}, size_t{2}, size_t{3}, size_t{7}, size_t{16},
                       size_t{32}, size_t{64}, size_t{128}}) {
    check_batch(ReadOptions(), batch, model);
  }

  // Snapshot read: every key goes through the per-key oracle path
  // (is_latest=false), still sharing the batch's route grouping.
  const Snapshot* snap = db->GetSnapshot();
  for (auto& entry : model) {
    const std::string updated = "new-" + entry.second;
    ASSERT_OK(db->Put(WriteOptions(), handles[1], entry.first, updated));
    entry.second = updated;
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  {
    ReadOptions ro;
    ro.snapshot = snap;
    std::map<std::string, std::string> old;
    for (const auto& entry : model) {
      old[entry.first] = entry.second.substr(4);  // strip "new-"
    }
    for (size_t batch : {size_t{3}, size_t{16}, size_t{32}}) {
      check_batch(ro, batch, old);
    }
  }
  for (size_t batch : {size_t{16}, size_t{32}}) {
    check_batch(ReadOptions(), batch, model);
  }
  db->ReleaseSnapshot(snap);

  // Deletes are visible as NotFound through the grouped batch.
  std::map<std::string, std::string> after_delete = model;
  for (uint32_t db_id = 0; db_id < 64; db_id += 8) {
    const std::string key = GaussdbIndexKey(db_id, 7, "row-0");
    ASSERT_OK(db->Delete(WriteOptions(), handles[1], key));
    after_delete.erase(key);
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));
  for (size_t batch : {size_t{7}, size_t{32}, size_t{128}}) {
    check_batch(ReadOptions(), batch, after_delete);
  }

  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

// Differential read correctness for the table-hash route mode: randomized
// Put/Delete/DeleteRange/Flush on many tables (ranges stay inside one table,
// as GaussDB guarantees) with all read surfaces checked against the model,
// including after reopen. The strict GaussDB comparator records any
// comparison against a non-packed operand.
TEST(EpochNewPathTest, GaussdbTableHashRangeReadDifferential) {
  const std::string path = TestPath("gaussdb_table_hash_differential");
  Options options = EpochOptions();
  options.comparator = IndexTupleLikeComparator::Get();
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 2;  // 4 bottom routes
  options.epoch_slab_options.path_assignment_mode = PathAssignmentMode::kHash;
  options.epoch_slab_options.route_router =
      std::make_shared<const TableHashRouteRouter>();
  options.create_missing_column_families = true;
  ASSERT_OK(DestroyDB(path, options));
  std::vector<ColumnFamilyDescriptor> cf_descs = {
      ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                             ColumnFamilyOptions(options)),
      ColumnFamilyDescriptor("index", ReadIndexCfOptions(options))};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  auto* engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  ASSERT_EQ(engine->column_family()->GetName(), "index");
  const Comparator* cmp = IndexTupleLikeComparator::Get();
  IndexTupleLikeComparator::ResetViolations();

  const uint32_t db_ids[] = {0, 17, 64, 128, 255};
  std::vector<std::string> keys;
  for (uint32_t db_id : db_ids) {
    for (uint32_t table_id : {7u, 8u}) {
      for (int row = 0; row < 8; ++row) {
        keys.push_back(
            GaussdbIndexKey(db_id, table_id, "row-" + std::to_string(row)));
      }
    }
  }
  // Range candidates stay inside table (17, 7): the GaussDB contract never
  // crosses a (db_id, table_id) boundary.
  std::vector<std::string> range_candidates;
  for (int row = 0; row < 8; ++row) {
    range_candidates.push_back(
        GaussdbIndexKey(17, 7, "row-" + std::to_string(row)));
  }
  range_candidates.push_back(GaussdbIndexKey(17, 7, ""));
  RangeModel model((RangeModelCmp{cmp}));
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i % 3 != 2) {
      const std::string value = "seed-" + std::to_string(i);
      ASSERT_OK(db->Put(WriteOptions(), handles[1], keys[i], value));
      model[keys[i]] = value;
    }
  }
  ASSERT_OK(db->Flush(FlushOptions(), handles[1]));
  ASSERT_OK(engine->WaitForCompactionDrain(30000));

  std::mt19937 rng(0x7ab1);
  ApplyRandomRangeOps(db.get(), handles[1], engine, cmp, &model, keys,
                      range_candidates, &rng, 1200, "hash phase 1");
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "hash phase 1");
  // T1 on the table-hash router: same-table bounds resolve to one route and
  // take the route-local merge; the model diff proves the result is exact.
  EXPECT_GT(engine->GetMetrics().route_local_iter, 0U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();

  options.create_if_missing = false;
  ASSERT_OK(DB::Open(options, path, cf_descs, &handles, &raw));
  db.reset(raw);
  engine = EpochImpl(db.get())->epoch_engine();
  ASSERT_NE(engine, nullptr);
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "hash after reopen");
  ApplyRandomRangeOps(db.get(), handles[1], engine, cmp, &model, keys,
                      range_candidates, &rng, 800, "hash phase 2");
  VerifyRangeReadSurfaces(db.get(), handles[1], cmp, model, keys, ReadOptions(),
                          "hash phase 2");
  EXPECT_EQ(IndexTupleLikeComparator::Violations().load(), 0U);
  for (auto* handle : handles) delete handle;
  handles.clear();
  db.reset();
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
