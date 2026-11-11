// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include "rocksdb/utilities/tiered_sst_file_system.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace {
constexpr const char* kJournal = ".sst-placement";
constexpr const char* kStage = ".local-stage";
constexpr const char* kAlias = ".local-data";
enum CopyKind : unsigned char { Remote = 0, Local = 1, Alias = 2 };
bool EndsWith(const std::string& f, const std::string& suffix) {
  return f.size() >= suffix.size() &&
         f.compare(f.size() - suffix.size(), suffix.size(), suffix) == 0;
}
// Collapse redundant separators without resolving symlinks or parent paths.
// Preserve URI schemes for filesystem implementations that accept them.
std::string PathKey(const std::string& path) {
  std::string key;
  key.reserve(path.size());
  const auto scheme = path.find("://");
  for (size_t i = 0; i < path.size(); ++i) {
    if (path[i] == '/' && !key.empty() && key.back() == '/' &&
        !(scheme != std::string::npos && i == scheme + 2))
      continue;
    key.push_back(path[i]);
  }
  return key;
}
// Almost every routed path is already canonical. Avoid allocating a copy of
// the full path on the read/write/registration fast path; only paths with a
// redundant separator need normalization.
bool HasRedundantSeparator(const std::string& path) {
  const auto scheme = path.find("://");
  const size_t first = scheme == std::string::npos ? 1 : scheme + 3;
  for (size_t i = first; i < path.size(); ++i) {
    if (path[i] == '/' && path[i - 1] == '/') return true;
  }
  return false;
}
const std::string& PathKeyView(const std::string& path,
                               std::string* normalized) {
  if (!HasRedundantSeparator(path)) return path;
  *normalized = PathKey(path);
  return *normalized;
}
std::string Basename(const std::string& f) {
  auto p = f.find_last_of("/\\");
  return f.substr(p == std::string::npos ? 0 : p + 1);
}
std::string Parent(const std::string& f) {
  auto p = f.find_last_of("/\\");
  return p == std::string::npos ? "." : (p == 0 ? "/" : f.substr(0, p));
}
// DB paths may include a trailing separator. Keep journal and MANIFEST
// registrations in the same routing entry without resolving symlinks or URIs.
std::string DirectoryKey(std::string dir) {
  dir = PathKey(dir);
  while (dir.size() > 1 && dir.back() == '/') dir.pop_back();
  return dir;
}
std::string ChildPath(const std::string& dir, const std::string& name) {
  return dir + (!dir.empty() && dir.back() == '/' ? "" : "/") + name;
}
// POSIX unlink/rmdir report ENOENT as IOError/PathNotFound, whereas
// other backends use NotFound. Both mean there is no copy left to clean.
bool Missing(const IOStatus& s) {
  return s.IsNotFound() || s.IsPathNotFound();
}
bool IsSst(const std::string& f) {
  auto n = Basename(f);
  if (EndsWith(n, ".sst") || EndsWith(n, ".ldb")) return true;
  if (!EndsWith(n, ".trash")) return false;
  for (auto ext : {".sst", ".ldb"}) {
    auto p = n.rfind(ext);
    if (p != std::string::npos && p + 4 <= n.size() - 6 &&
        n.find_first_not_of("0123456789", p + 4) >= n.size() - 6)
      return true;
  }
  return false;
}
bool Internal(const std::string& f) {
  if (Basename(f) == kJournal) return true;
  for (auto suffix :
       {kStage, kAlias, ".local", ".local-copy", ".uploading", ".uploaded"})
    if (EndsWith(f, suffix) &&
        IsSst(f.substr(0, f.size() - std::strlen(suffix))))
      return true;
  return false;
}
struct StorageCopy {
  std::shared_ptr<FileSystem> fs;
  std::string path;
  CopyKind kind;
  bool ready = false, present = false;
  std::atomic<bool> retired{false};
  std::weak_ptr<void> readers;
};
// Capacity and migration state is deliberately lock-free on the file path.
// Only the drain coordinator and the opt-in status waiter use blocking state.
struct ScopeState {
  std::atomic<uint64_t> budget{0};
  // Active local bytes: SSTs whose current route is local. Retired local
  // copies pinned by readers are excluded so a completed migration resets
  // capacity even though the kernel still holds those payloads.
  std::atomic<uint64_t> bytes{0};
  // Actual known bytes on local storage, including retired reader-pinned
  // copies and completed prefetches. Observability only; never admission.
  std::atomic<uint64_t> physical_bytes{0};
  std::atomic<bool> draining{false};
  std::atomic<bool> remote_only{false};
  std::atomic<unsigned> pending_local{0};
  std::atomic<uint64_t> completed_drains{0};
  std::atomic<uint64_t> failed_transfers{0};
};
struct Entry {
  std::mutex mutex;
  std::string name;
  std::shared_ptr<StorageCopy> copies[3];
  CopyKind current = Remote;
  bool valid = false, override_metadata = false, stage_ready = false;
  uint64_t size = 0;
  uint64_t accounted_bytes = 0, accounted_unknown = 0;
  uint64_t active_bytes = 0;
  std::string budget_scope;
  std::shared_ptr<ScopeState> scope;
  bool size_known = false;
  // A route discovered from a directory listing or a first read is useful
  // immediately but is not authoritative. A later MANIFEST registration may
  // correct it without having to pretend the journal selected it.
  bool provisional = false;
  // Set while a local output is incomplete. The drain waits for it to be
  // registered, so it can never copy a partially written SST.
  std::atomic<bool> writing{false};
  // True only when this output participates in the per-DB checkpoint barrier.
  // Direct low-level writers without a DB/CF scope are not waited for.
  bool writer_counted = false;
  // Filesystem that admitted the local output. Registration through a shared
  // routing entry releases this owner's writer count even if the registration
  // itself is performed by a different wrapper instance.
  std::weak_ptr<void> writing_owner;
  std::atomic<bool> cancelled{false};
};
struct Journal {
  std::mutex mutex;
  std::unique_ptr<FSWritableFile> writer;
  uint64_t valid_size = 0;
  bool truncate_tail = false, exists = false;
};
struct RoutingState {
  std::atomic<uint64_t> local_bytes{0}, local_unknown{0};
  std::atomic<uint64_t> local_peak{0};
  std::mutex scope_mutex;
  std::unordered_map<std::string, std::shared_ptr<ScopeState>> scopes;
  std::shared_mutex mutex;
  std::unordered_map<std::string, std::shared_ptr<Entry>> files;
  std::map<std::string, std::shared_ptr<Journal>> journals;
  std::set<std::string> loaded;
  // Directories that have ever contained a remote SST must merge the original
  // backend listing. A directory with no such history is all-local and skips
  // the remote LIST entirely.
  std::mutex remote_dir_mutex;
  std::unordered_set<std::string> remote_dirs;
  // CF paths registered by the DB. Only these directories can take the
  // all-local fast path; metadata directories are never skipped.
  std::unordered_set<std::string> sst_dirs;
  std::mutex drain_mutex;
  std::condition_variable drain_cv;
};
std::shared_ptr<RoutingState> SharedRouting(FileSystem* remote,
                                            FileSystem* local) {
  static std::mutex mutex;
  static std::map<std::pair<FileSystem*, FileSystem*>,
                  std::weak_ptr<RoutingState>>
      states;
  std::lock_guard<std::mutex> lock(mutex);
  for (auto i = states.begin(); i != states.end();) {
    if (i->second.expired())
      i = states.erase(i);
    else
      ++i;
  }
  auto& weak = states[{remote, local}];
  auto state = weak.lock();
  if (!state) weak = state = std::make_shared<RoutingState>();
  return state;
}
struct ReaderLease {
  std::shared_ptr<StorageCopy> copy;
  std::weak_ptr<void> self;
  std::function<void(std::weak_ptr<void>)> release;
  ~ReaderLease() {
    if (copy->retired.load(std::memory_order_acquire)) release(self);
  }
};
// Serialize lifecycle changes of the same immutable identity, not unrelated
// SST I/O. Weak entries disappear once no operation uses them. Shared across
// wrapper instances in the owning process; ordinary reads do not take these
// locks and keep using the old copy until publication.
class SstOperationLocks {
 public:
  explicit SstOperationLocks(std::initializer_list<std::string> files)
      : names_(files) {
    for (auto& name : names_) name = PathKey(name);
    std::sort(names_.begin(), names_.end());
    names_.erase(std::unique(names_.begin(), names_.end()), names_.end());
    {
      std::lock_guard<std::mutex> lock(RegistryMutex());
      for (const auto& f : names_) {
        auto& weak = Registry()[f];
        auto mutex = weak.lock();
        if (!mutex) weak = mutex = std::make_shared<std::mutex>();
        mutexes_.push_back(std::move(mutex));
      }
    }
    for (const auto& mutex : mutexes_) locks_.emplace_back(*mutex);
  }
  ~SstOperationLocks() {
    locks_.clear();
    mutexes_.clear();
    std::lock_guard<std::mutex> lock(RegistryMutex());
    for (const auto& f : names_) {
      auto it = Registry().find(f);
      if (it != Registry().end() && it->second.expired()) Registry().erase(it);
    }
  }

 private:
  static std::mutex& RegistryMutex() {
    static std::mutex mutex;
    return mutex;
  }
  static std::unordered_map<std::string, std::weak_ptr<std::mutex>>&
  Registry() {
    static std::unordered_map<std::string, std::weak_ptr<std::mutex>> registry;
    return registry;
  }
  std::vector<std::string> names_;
  std::vector<std::shared_ptr<std::mutex>> mutexes_;
  std::vector<std::unique_lock<std::mutex>> locks_;
};

// Directory sync must cover the marker as well as the normal backend's
// directory entries. Under the GaussDB OBS wrapper these can be the same
// physical directory; syncing both is still correct.
class TieredDirectory final : public FSDirectory {
 public:
  TieredDirectory(std::unique_ptr<FSDirectory> remote,
                  std::unique_ptr<FSDirectory> local)
      : remote_(std::move(remote)), local_(std::move(local)) {}
  IOStatus Fsync(const IOOptions& opts, IODebugContext* dbg) override {
    auto s = local_->Fsync(opts, dbg);
    return s.ok() ? remote_->Fsync(opts, dbg) : s;
  }
  IOStatus FsyncWithDirOptions(const IOOptions& opts, IODebugContext* dbg,
                               const DirFsyncOptions&) override {
    // A rename hint names an entry on only one backend. Sync the complete
    // directories instead of asking the other backend to open that entry.
    return Fsync(opts, dbg);
  }
  IOStatus Close(const IOOptions& opts, IODebugContext* dbg) override {
    auto s = local_->Close(opts, dbg);
    auto rs = remote_->Close(opts, dbg);
    return s.ok() ? rs : s;
  }
  size_t GetUniqueId(char* id, size_t size) const override {
    return remote_->GetUniqueId(id, size);
  }

 private:
  std::unique_ptr<FSDirectory> remote_, local_;
};

class TieredSstFileSystem final
    : public FileSystemWrapper,
      public std::enable_shared_from_this<TieredSstFileSystem> {
 public:
  TieredSstFileSystem(const std::shared_ptr<FileSystem>& remote,
                      const std::shared_ptr<FileSystem>& local,
                      const std::string& db_dir, const std::string& wal_dir)
      : FileSystemWrapper(remote),
        local_(local),
        state_(SharedRouting(remote.get(), local.get())),
        db_dir_(db_dir.empty() ? "" : DirectoryKey(db_dir)),
        wal_dir_(wal_dir.empty() ? db_dir_ : DirectoryKey(wal_dir)) {}
  const char* Name() const override { return "TieredSstFileSystem"; }

  IOStatus Register(const std::string& f, SstFilePlacement placement,
                    uint64_t size, const std::string& scope) {
    auto e = Ensure(f);
    std::lock_guard<std::mutex> lock(e->mutex);
    BindScopeLocked(e, scope);
    // A manifest registration corrects a provisional listing/first-read
    // route. A durable journal entry (override_metadata) remains newer than
    // the MANIFEST, so it is never overwritten here.
    if ((!e->valid || e->provisional) && !e->override_metadata) {
      e->current = placement == SstFilePlacement::kLocal ? Local : Remote;
      e->copies[e->current]->ready = e->copies[e->current]->present = true;
      e->valid = true;
      e->provisional = false;
    }
    e->size = size;
    e->size_known = true;
    // Completion of a local output: the drain and the checkpoint writer
    // barrier may now observe a complete, registered SST.
    ReleaseLocalWriteLocked(e);
    ReaccountLocked(e);
    return IOStatus::OK();
  }
  IOStatus Placement(const std::string& f, SstFilePlacement* placement) {
    auto e = Find(f);
    if (!e) return Unknown(f);
    std::lock_guard<std::mutex> lock(e->mutex);
    if (!e->valid) return Unknown(f);
    *placement = e->current == Remote ? SstFilePlacement::kRemote
                                      : SstFilePlacement::kLocal;
    return IOStatus::OK();
  }

  IOStatus LocalSpace(const std::string& directory, LocalSstSpace* out) {
    if (!out) return IOStatus::InvalidArgument("null local space output");
    *out = {};
    if (directory.empty()) {
      out->bytes = state_->local_bytes.load(std::memory_order_relaxed);
      out->peak_bytes = state_->local_peak.load(std::memory_order_relaxed);
      out->unknown_size_files =
          state_->local_unknown.load(std::memory_order_relaxed);
      return IOStatus::OK();
    }
    const auto dir = DirectoryKey(directory);
    std::vector<std::shared_ptr<Entry>> entries;
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      for (const auto& item : state_->files) {
        if (Parent(item.first) == dir) {
          entries.push_back(item.second);
        }
      }
    }
    for (const auto& e : entries) {
      std::lock_guard<std::mutex> lock(e->mutex);
      for (auto kind : {Local, Alias}) {
        if (!e->copies[kind]->present) continue;
        if (e->size_known)
          out->bytes += e->size;
        else
          ++out->unknown_size_files;
      }
      if (e->stage_ready) {
        if (e->size_known)
          out->bytes += e->size;
        else
          ++out->unknown_size_files;
      }
    }
    return IOStatus::OK();
  }
  IOStatus DrainStatus(const std::string& scope, SstDrainStatus* status) {
    if (!status) return IOStatus::InvalidArgument("null drain status");
    FillDrainStatus(scope, status);
    return IOStatus::OK();
  }
  IOStatus WaitForDrain(const std::string& scope, uint64_t timeout_ms,
                        SstDrainStatus* status) {
    if (!status) return IOStatus::InvalidArgument("null drain status");
    return WaitDrain(scope, timeout_ms, status);
  }
  IOStatus SetRemoteOnly(bool remote_only) {
    {
      std::unique_lock<std::shared_mutex> admission(admission_mutex_);
      remote_only_ = remote_only;
      if (!remote_only) return IOStatus::OK();
      // The unique lock drains every writer that already observed the old
      // value; all of them have either published a local route and counted
      // themselves, or will now choose remote. Release it before waiting so
      // concurrent flush/compaction outputs are not needlessly stalled.
    }
    while (local_writers_.load(std::memory_order_acquire) != 0) {
      std::unique_lock<std::mutex> wait(writer_wait_mutex_);
      writer_wait_cv_.wait_for(wait, std::chrono::milliseconds(50), [&] {
        return local_writers_.load(std::memory_order_acquire) == 0;
      });
    }
    return IOStatus::OK();
  }
  bool RemoteOnlyFor(const std::string& f) {
    std::shared_lock<std::shared_mutex> admission(admission_mutex_);
    return remote_only_ && InDbDir(f);
  }
  bool InDbDir(const std::string& f) {
    if (db_dir_.empty()) return true;
    std::string normalized;
    return PathContains(db_dir_, PathKeyView(f, &normalized));
  }
  // Also covers an ingestion hard link that has a durable local route but no
  // MANIFEST edit yet; a live-file listing cannot see such a payload.
  IOStatus MigrateLocalSstsToRemote(uint64_t* migrated) {
    if (migrated) *migrated = 0;
    if (state_->local_bytes.load(std::memory_order_relaxed) == 0 &&
        state_->local_unknown.load(std::memory_order_relaxed) == 0) {
      // This counter includes retired and reader-pinned local copies, so zero
      // means no physical payload can transition to a local route here: the
      // barrier already blocks new local writers and links. Unknown-size files
      // are tracked separately and must not bypass the sweep.
      return IOStatus::OK();
    }
    std::vector<std::shared_ptr<Entry>> entries;
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      for (const auto& item : state_->files) {
        if (!db_dir_.empty() && !PathContains(db_dir_, item.first)) continue;
        entries.push_back(item.second);
      }
    }
    for (const auto& e : entries) {
      std::string name;
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        if (!e->valid || e->current == Remote) continue;
        name = e->name;
      }
      SstTransferResult result;
      auto s = Move(name, true, &result, IOOptions(), nullptr);
      if (Missing(s)) continue;
      if (!s.ok()) return s;
      if (migrated) ++*migrated;
    }
    return IOStatus::OK();
  }

  IOStatus NewWritableFile(const std::string& f, const FileOptions& fo,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->NewWritableFile(f, fo, out, dbg);
    SstOperationLocks operation({f});
    if (auto old = Find(f)) {
      // A replayed tombstone can still list retired copies already unlinked
      // before shutdown. Reconcile them before RocksDB reuses an abandoned
      // output number during WAL recovery; live reader leases still block it.
      auto cleanup = Clean(old, fo.io_options, dbg);
      if (!cleanup.ok()) return cleanup;
      std::lock_guard<std::mutex> lock(old->mutex);
      bool occupied = old->valid;
      for (const auto& copy : old->copies) occupied |= copy->present;
      if (occupied)
        return IOStatus::InvalidArgument(
            "immutable SST identity already exists", f);
    }
    auto e = Ensure(f);
    std::shared_ptr<ScopeState> capacity_scope;
    bool local_pending = false, start_drain = false, count_writer = false;
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      BindScopeLocked(e, fo.sst_local_storage_scope);
      capacity_scope = e->scope;
      e->size = 0;
      e->size_known = false;
      ReaccountLocked(e);
    }
    auto kind =
        fo.sst_file_placement == SstFilePlacement::kLocal ? Local : Remote;
    // The checkpoint barrier and local-writer accounting share the admission
    // lock. A barrier cannot complete between observing remote_only_ and
    // publishing a local output, so "barrier enabled" really means every
    // local output has either finished registering or never started.
    {
      std::shared_lock<std::shared_mutex> admission(admission_mutex_);
      const bool barrier = remote_only_ && InDbDir(f);
      if (barrier) kind = Remote;
      if (!barrier && kind == Local && capacity_scope &&
          local_.get() != target()) {
        const uint64_t budget = fo.sst_local_storage_budget;
        // This store is the only budget update on the output path. It is a
        // relaxed atomic: an old value can only delay/accelerate a drain by
        // one output, never corrupt placement or accounting.
        capacity_scope->budget.store(budget, std::memory_order_relaxed);
        const uint64_t used =
            capacity_scope->bytes.load(std::memory_order_acquire);
        const bool draining =
            capacity_scope->draining.load(std::memory_order_acquire);
        if (draining || (budget != 0 && used >= budget)) {
          // Capacity is already reached (or a drain is still retiring
          // copies). This output itself must go remote; the requested drain
          // handles all SSTs that were local at the check.
          kind = Remote;
          start_drain = budget != 0;
          capacity_scope->remote_only.store(true, std::memory_order_release);
        } else if (capacity_scope->remote_only.exchange(
                       false, std::memory_order_acq_rel)) {
          // Capacity recovered (for example through deletion) without a
          // drain. The pre-write check is authoritative; no lock is taken.
          NotifyDrainWaiters();
        }
      }
      if (kind == Local && capacity_scope) {
        capacity_scope->pending_local.fetch_add(1, std::memory_order_acq_rel);
        local_pending = true;
        // DB-scoped wrappers (db_dir supplied by DB::Open) and callers that
        // supply a DB/CF scope always register through VersionBuilder or
        // DeleteFile. A bare low-level writer may never register, so it must
        // not be able to block a checkpoint barrier forever.
        if (!fo.sst_local_storage_scope.empty() || !db_dir_.empty()) {
          local_writers_.fetch_add(1, std::memory_order_acq_rel);
          count_writer = true;
        }
      }
    }
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      e->writing.store(local_pending, std::memory_order_release);
      e->writer_counted = count_writer;
      if (local_pending) e->writing_owner = shared_from_this();
    }
    if (start_drain) MaybeStartDrain(capacity_scope);
    auto copy = e->copies[kind];
    auto s = copy->fs->NewWritableFile(copy->path, fo, out, dbg);
    if (!s.ok()) {
      std::lock_guard<std::mutex> lock(e->mutex);
      ReleaseLocalWriteLocked(e);
      return s;
    }
    // Replacing a deleted identity must supersede its durable tombstone even
    // for a remote output, or the next open would hide the new SST.
    if (kind == Local || e->override_metadata) {
      s = Persist(e, kind, 0, false, true, fo.io_options, dbg);
      if (!s.ok()) {
        auto cs = (*out)->Close(fo.io_options, dbg);
        cs.PermitUncheckedError();
        out->reset();
        cs = copy->fs->DeleteFile(copy->path, fo.io_options, dbg);
        cs.PermitUncheckedError();
        std::lock_guard<std::mutex> lock(e->mutex);
        ReleaseLocalWriteLocked(e);
        ReaccountLocked(e);
        return s;
      }
    }
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      copy->ready = copy->present = true;
      e->current = kind;
      e->valid = true;
      e->provisional = false;
      ReaccountLocked(e);
    }
    return IOStatus::OK();
  }

  // Read/write opens use the durable route. Only a missing physical copy
  // (recovery, partially copied metadata, stale journal, local disk loss)
  // probes the other medium; the normal hot path never does.
  template <typename T>
  IOStatus OpenRouted(
      const std::string& f, const FileOptions& fo, std::unique_ptr<T>* out,
      IODebugContext* dbg,
      IOStatus (FileSystem::*open)(const std::string&, const FileOptions&,
                                   std::unique_ptr<T>*, IODebugContext*)) {
    std::shared_ptr<StorageCopy> copy;
    std::shared_ptr<void> pin;
    auto s = Pin(f, &copy, &pin);
    if (!s.ok()) return s;
    s = (copy->fs.get()->*open)(copy->path, fo, out, dbg);
    if (!Missing(s)) {
      if (s.ok()) (*out)->SetSstStorageLease(std::move(pin));
      return s;
    }
    if (out) out->reset();
    auto recovered = RecoverAndPin(f, copy, fo.io_options, dbg, &copy, &pin);
    if (!recovered.ok()) return recovered.IsCorruption() ? recovered : s;
    s = (copy->fs.get()->*open)(copy->path, fo, out, dbg);
    if (s.ok()) (*out)->SetSstStorageLease(std::move(pin));
    return s;
  }
  IOStatus NewRandomAccessFile(const std::string& f, const FileOptions& fo,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->NewRandomAccessFile(f, fo, out, dbg);
    return OpenRouted(f, fo, out, dbg, &FileSystem::NewRandomAccessFile);
  }
  IOStatus NewSequentialFile(const std::string& f, const FileOptions& fo,
                             std::unique_ptr<FSSequentialFile>* out,
                             IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->NewSequentialFile(f, fo, out, dbg);
    return OpenRouted(f, fo, out, dbg, &FileSystem::NewSequentialFile);
  }
  IOStatus ReopenWritableFile(const std::string& f, const FileOptions& fo,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->ReopenWritableFile(f, fo, out, dbg);
    return OpenRouted(f, fo, out, dbg, &FileSystem::ReopenWritableFile);
  }
  IOStatus NewRandomRWFile(const std::string& f, const FileOptions& fo,
                           std::unique_ptr<FSRandomRWFile>* out,
                           IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->NewRandomRWFile(f, fo, out, dbg);
    return OpenRouted(f, fo, out, dbg, &FileSystem::NewRandomRWFile);
  }

  IOStatus NewMemoryMappedFileBuffer(
      const std::string& f,
      std::unique_ptr<MemoryMappedFileBuffer>* out) override {
    if (IsSst(f))
      return IOStatus::NotSupported(
          "use mmap RandomAccessFile for migratable SSTs");
    return target()->NewMemoryMappedFileBuffer(f, out);
  }
  IOStatus ReuseWritableFile(const std::string& f, const std::string& old,
                             const FileOptions& fo,
                             std::unique_ptr<FSWritableFile>* out,
                             IODebugContext* dbg) override {
    if (IsSst(f) || IsSst(old))
      return IOStatus::NotSupported("SST identities cannot be recycled");
    return target()->ReuseWritableFile(f, old, fo, out, dbg);
  }
  IOStatus FileExists(const std::string& f, const IOOptions& io,
                      IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->FileExists(f, io, dbg);
    auto e = Find(f);
    if (!e) return Unknown(f);
    std::lock_guard<std::mutex> lock(e->mutex);
    return e->valid ? IOStatus::OK() : Unknown(f);
  }
  IOStatus GetFileSize(const std::string& f, const IOOptions& io,
                       uint64_t* size, IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->GetFileSize(f, io, size, dbg);
    auto e = Find(f);
    std::shared_ptr<StorageCopy> copy;
    std::shared_ptr<void> pin;
    if (!e) {
      // External SST writers may use the original Env. Ingestion starts by
      // querying their physical size; discover only on this explicit query.
      FileOptions fo;
      fo.io_options = io;
      auto s = DiscoverAndPin(f, fo, dbg, &copy, &pin);
      if (!s.ok()) return s;
    } else {
      auto s = Pin(f, &copy, &pin);
      if (!s.ok()) return s;
    }
    // FileSystem callers use this to validate physical SST sizes against the
    // MANIFEST. Returning the registered size would conceal truncation or
    // corruption. Transfer admission still uses its separate cached Size().
    auto s = copy->fs->GetFileSize(copy->path, io, size, dbg);
    if (Missing(s)) {
      auto recovered = RecoverAndPin(f, copy, io, dbg, &copy, &pin);
      if (recovered.ok())
        s = copy->fs->GetFileSize(copy->path, io, size, dbg);
      else if (recovered.IsCorruption())
        s = recovered;
    }
    if (s.ok()) {
      e = Find(f);
      if (e) {
        std::lock_guard<std::mutex> lock(e->mutex);
        e->size = *size;
        e->size_known = true;
        ReaccountLocked(e);
      }
    }
    return s;
  }
#define METADATA_ROUTED(method, type)                                      \
  IOStatus method(const std::string& f, const IOOptions& io, type* value,  \
                  IODebugContext* dbg) override {                          \
    if (!IsSst(f)) return target()->method(f, io, value, dbg);             \
    std::shared_ptr<StorageCopy> copy;                                     \
    std::shared_ptr<void> pin;                                             \
    auto s = Pin(f, &copy, &pin);                                          \
    if (!s.ok()) return s;                                                 \
    s = copy->fs->method(copy->path, io, value, dbg);                      \
    if (Missing(s)) {                                                      \
      auto recovered = RecoverAndPin(f, copy, io, dbg, &copy, &pin);       \
      if (recovered.ok()) s = copy->fs->method(copy->path, io, value, dbg);\
      else if (recovered.IsCorruption()) s = recovered;                    \
    }                                                                      \
    return s;                                                              \
  }
  METADATA_ROUTED(GetFileModificationTime, uint64_t)
  METADATA_ROUTED(NumFileLinks, uint64_t)
#undef METADATA_ROUTED
  IOStatus Truncate(const std::string& f, size_t n, const IOOptions& io,
                    IODebugContext* dbg) override {
    if (IsSst(f)) return IOStatus::NotSupported("published SSTs are immutable");
    return target()->Truncate(f, n, io, dbg);
  }
  IOStatus AreFilesSame(const std::string& a, const std::string& b,
                        const IOOptions& io, bool* same,
                        IODebugContext* dbg) override {
    if (!IsSst(a) && !IsSst(b))
      return target()->AreFilesSame(a, b, io, same, dbg);
    std::shared_ptr<StorageCopy> ca, cb;
    std::shared_ptr<void> pa, pb;
    auto s = Pin(a, &ca, &pa);
    if (s.ok()) s = Pin(b, &cb, &pb);
    if (!s.ok()) return s;
    if (ca->fs != cb->fs) {
      *same = false;
      return IOStatus::OK();
    }
    auto result = ca->fs->AreFilesSame(ca->path, cb->path, io, same, dbg);
    if (Missing(result)) {
      auto recovered = RecoverAndPin(a, ca, io, dbg, &ca, &pa);
      if (recovered.IsCorruption()) return recovered;
      if (!recovered.ok()) return result;
    } else {
      return result;
    }
    if (ca->fs != cb->fs) {
      *same = false;
      return IOStatus::OK();
    }
    result = ca->fs->AreFilesSame(ca->path, cb->path, io, same, dbg);
    if (!Missing(result)) return result;
    auto recovered = RecoverAndPin(b, cb, io, dbg, &cb, &pb);
    if (recovered.IsCorruption()) return recovered;
    if (!recovered.ok()) return result;
    if (ca->fs != cb->fs) {
      *same = false;
      return IOStatus::OK();
    }
    return ca->fs->AreFilesSame(ca->path, cb->path, io, same, dbg);
  }
  IOStatus DeleteFile(const std::string& f, const IOOptions& io,
                      IODebugContext* dbg) override {
    if (!IsSst(f)) return target()->DeleteFile(f, io, dbg);
    SstOperationLocks operation({f});
    auto e = Find(f);
    if (!e) return Unknown(f);
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      e->valid = false;
      e->override_metadata = true;
      e->provisional = false;
      for (auto& copy : e->copies)
        if (copy->present) copy->retired.store(true, std::memory_order_release);
      ReleaseLocalWriteLocked(e);
      ReaccountLocked(e);
    }
    auto s = Persist(e, Remote, Retired(e), true, false, io, dbg);
    if (s.ok()) s = Clean(e, io, dbg);
    return s;
  }
  IOStatus LinkFile(const std::string& a, const std::string& b,
                    const IOOptions& io, IODebugContext* dbg) override {
    if (!IsSst(a)) return target()->LinkFile(a, b, io, dbg);
    SstOperationLocks operation({a, b});
    if (auto prior = Find(b)) {
      std::lock_guard<std::mutex> lock(prior->mutex);
      if (prior->valid)
        return IOStatus::InvalidArgument("SST link destination exists", b);
    }
    auto source = Find(a);
    if (!source) {
      // Export/import can supply an SST through metadata without first
      // querying its size through the routed filesystem. Discover both media
      // so a local export source is not mistaken for a missing remote file.
      FileOptions fo;
      fo.io_options = io;
      std::shared_ptr<StorageCopy> ignored_copy;
      std::shared_ptr<void> ignored_pin;
      auto discovered =
          DiscoverAndPinLocked(a, fo, dbg, &ignored_copy, &ignored_pin);
      if (!discovered.ok()) return discovered;
      source = Find(a);
    }
    std::shared_ptr<StorageCopy> copy;
    std::shared_ptr<void> pin;
    auto s = Pin(a, &copy, &pin);
    if (!s.ok()) return s;
    // A link of a local source publishes a new local route for `b`. Hold the
    // admission lock across the link and destination registration so a
    // checkpoint barrier either sees the new route in its following drain or
    // fails the link. A remote source needs no admission lock.
    std::shared_lock<std::shared_mutex> admission;
    auto local_link_blocked = [&]() -> bool {
      if (copy->kind == Remote) return false;
      if (!admission.owns_lock()) {
        admission = std::shared_lock<std::shared_mutex>(admission_mutex_);
      }
      return remote_only_ && InDbDir(b);
    };
    if (local_link_blocked())
      return IOStatus::Busy(
          "SST local placement is blocked by the checkpoint barrier");
    s = copy->fs->LinkFile(copy->path, b, io, dbg);
    if (Missing(s)) {
      auto recovered = RecoverAndPinLocked(a, copy, io, dbg, &copy, &pin);
      if (recovered.IsCorruption()) return recovered;
      if (recovered.ok()) {
        if (local_link_blocked())
          return IOStatus::Busy(
              "SST local placement is blocked by the checkpoint barrier");
        s = copy->fs->LinkFile(copy->path, b, io, dbg);
      }
    }
    if (!s.ok()) return s;
    auto dest = Ensure(b);
    auto kind = copy->kind == Remote ? Remote : Local;
    {
      std::lock_guard<std::mutex> lock(dest->mutex);
      dest->current = kind;
      dest->copies[kind]->ready = dest->copies[kind]->present = true;
      dest->valid = true;
      dest->provisional = false;
    }
    {
      std::scoped_lock lock(source->mutex, dest->mutex);
      BindScopeLocked(dest, source->budget_scope);
      dest->size = source->size;
      dest->size_known = source->size_known;
      ReaccountLocked(dest);
    }
    // Checkpoint's copied manifest can describe the original medium, so the
    // destination also needs a durable location override, even when remote.
    s = Persist(dest, kind, 0, false, true, io, dbg);
    return s;
  }
  IOStatus RenameFile(const std::string& a, const std::string& b,
                      const IOOptions& io, IODebugContext* dbg) override {
    if (a == b) return FileExists(a, io, dbg);
    SstOperationLocks operation({a, b});
    if (IsSst(a)) {
      if (!IsSst(b))
        return IOStatus::NotSupported("SST rename must retain identity");
      auto e = Find(a);
      if (!e) return Unknown(a);
      if (auto dst = Find(b)) {
        std::lock_guard<std::mutex> lock(dst->mutex);
        if (dst->valid)
          return IOStatus::InvalidArgument("SST rename destination exists", b);
      }
      std::unique_lock<std::mutex> entry_lock(e->mutex);
      if (!e->valid) return Unknown(a);
      for (const auto& copy : e->copies)
        if (!copy->readers.expired())
          return IOStatus::Busy("SST has active readers", a);
      const auto kind = e->current;
      // All copies belong to this identity. Move them without opening or
      // probing either backend; lifecycle operations are serialized per SST.
      for (auto& copy : e->copies)
        if (copy->ready) {
          auto dest = Physical(b, copy->kind);
          auto s = copy->fs->RenameFile(copy->path, dest, io, dbg);
          if (!s.ok()) return s;
          copy->path = dest;
        }
      if (e->stage_ready) {
        auto s = local_->RenameFile(a + kStage, b + kStage, io, dbg);
        if (!s.ok()) return s;
      }
      entry_lock.unlock();
      auto s = Persist(e, Remote, 0, true, false, io, dbg);
      if (!s.ok()) return s;
      {
        std::unique_lock<std::shared_mutex> lock(state_->mutex);
        state_->files.erase(PathKey(a));
        state_->files[PathKey(b)] = e;
      }
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        e->name = PathKey(b);
        bool remote = kind == Remote;
        for (const auto& copy : e->copies)
          remote |= copy->kind == Remote && copy->present;
        if (remote) MarkRemoteDirectory(b);
      }
      return Persist(e, kind, Retired(e), false, true, io, dbg);
    }
    // Metadata and directory renames retain the original backend behavior.
    if (local_.get() == target()) {
      auto s = target()->RenameFile(a, b, io, dbg);
      if (s.ok()) Relocate(a, b);
      return s;
    }
    bool local_dir = false;
    auto ls = local_->FileExists(a, io, dbg);
    if (!ls.ok() && !Missing(ls)) return ls;
    if (ls.ok()) {
      ls = local_->IsDirectory(a, io, &local_dir, dbg);
      if (!ls.ok()) return ls;
    }
    auto s = target()->RenameFile(a, b, io, dbg);
    if (!s.ok()) return s;
    if (local_dir) {
      // The original backend may share its metadata namespace with local_
      // (as OBS does). Its rename then already moved the local directory.
      // Probe the source before attempting a second rename: POSIX rename's
      // ENOENT is an IOError, not necessarily a typed NotFound status.
      ls = local_->FileExists(a, io, dbg);
      if (!ls.ok() && !Missing(ls)) return ls;
      if (ls.ok()) {
        ls = local_->RenameFile(a, b, io, dbg);
        if (!ls.ok()) return ls;
      }
      Relocate(a, b);
    }
    return s;
  }
  IOStatus GetChildren(const std::string& directory, const IOOptions& io,
                       std::vector<std::string>* out,
                       IODebugContext* dbg) override {
    const auto dir = DirectoryKey(directory);
    auto s = LoadDirectory(dir);
    if (!s.ok()) return s;
    std::vector<std::string> remote, local;
    // A registered all-local SST directory never needs an object-store LIST.
    // Metadata directories and directories with any remote history still
    // merge the original backend.
    const bool query_remote =
        !AllLocalSstDirectory(dir) || RemoteDirectoryMayExist(dir);
    IOStatus rs;
    if (query_remote) {
      rs = target()->GetChildren(dir, io, &remote, dbg);
      if (!rs.ok() && !Missing(rs)) return rs;
    } else {
      rs = IOStatus::OK();
    }
    auto ls = local_->GetChildren(dir, io, &local, dbg);
    if (!ls.ok() && !Missing(ls)) return ls;
    if (query_remote) {
      if (!rs.ok() && !ls.ok()) return rs;
    } else if (!ls.ok()) {
      return ls;
    }
    std::set<std::string> names;
    if (query_remote) {
      for (const auto& name : remote) {
        if (Internal(name)) continue;
        if (!IsSst(name)) {
          names.insert(name);
          continue;
        }
        RegisterIfAbsent(ChildPath(dir, name), Remote);
        auto e = Find(ChildPath(dir, name));
        std::lock_guard<std::mutex> lock(e->mutex);
        if (e->valid) names.insert(name);
      }
    }
    // Only SST payloads belong to the optional local backend. WAL, MANIFEST,
    // log files and other metadata always come from the original namespace.
    // Merging local metadata would undo original-Env filters and fault hooks.
    for (const auto& name : local) {
      if (Internal(name) || !IsSst(name)) continue;
      auto e = Find(ChildPath(dir, name));
      if (e) {
        std::lock_guard<std::mutex> lock(e->mutex);
        if (e->valid && e->current == Local) names.insert(name);
      }
    }
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      for (const auto& pair : state_->files) {
        if (Parent(pair.first) != dir) continue;
        std::lock_guard<std::mutex> el(pair.second->mutex);
        if (pair.second->valid) names.insert(Basename(pair.first));
      }
    }
    out->assign(names.begin(), names.end());
    return IOStatus::OK();
  }
  IOStatus GetChildrenFileAttributes(const std::string& dir,
                                     const IOOptions& io,
                                     std::vector<FileAttributes>* out,
                                     IODebugContext* dbg) override {
    return FileSystem::GetChildrenFileAttributes(dir, io, out, dbg);
  }
  IOStatus CreateDir(const std::string& d, const IOOptions& io,
                     IODebugContext* dbg) override {
    auto s = target()->CreateDir(d, io, dbg);
    if (s.ok()) s = local_->CreateDirIfMissing(d, io, dbg);
    return s.ok() ? LoadDirectory(d) : s;
  }
  IOStatus CreateDirIfMissing(const std::string& d, const IOOptions& io,
                              IODebugContext* dbg) override {
    auto s = target()->CreateDirIfMissing(d, io, dbg);
    if (s.ok()) s = local_->CreateDirIfMissing(d, io, dbg);
    return s.ok() ? LoadDirectory(d) : s;
  }
  Status RegisterDbPaths(const std::vector<std::string>& paths) override {
    for (const auto& path : paths) {
      auto s = LoadDirectory(path);
      if (!s.ok()) return s;
    }
    {
      std::lock_guard<std::mutex> lock(state_->remote_dir_mutex);
      for (const auto& path : paths)
        state_->sst_dirs.insert(DirectoryKey(path));
    }
    return target()->RegisterDbPaths(paths);
  }
  Status UnregisterDbPaths(const std::vector<std::string>& paths) override {
    return target()->UnregisterDbPaths(paths);
  }
  IOStatus DeleteDir(const std::string& directory, const IOOptions& io,
                     IODebugContext* dbg) override {
    const auto d = DirectoryKey(directory);
    std::vector<std::pair<std::string, std::shared_ptr<Entry>>> entries;
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      for (const auto& pair : state_->files)
        if (Parent(pair.first) == d) entries.push_back(pair);
    }
    for (auto& pair : entries) {
      SstOperationLocks operation({pair.first});
      pair.second->cancelled.store(true);
      std::lock_guard<std::mutex> lock(pair.second->mutex);
      ReleaseLocalWriteLocked(pair.second);
      if (pair.second->scope) {
        pair.second->scope->bytes.fetch_sub(pair.second->active_bytes,
                                            std::memory_order_relaxed);
        pair.second->scope->physical_bytes.fetch_sub(
            pair.second->accounted_bytes, std::memory_order_relaxed);
      }
      state_->local_bytes.fetch_sub(pair.second->accounted_bytes);
      state_->local_unknown.fetch_sub(pair.second->accounted_unknown);
      pair.second->accounted_bytes = pair.second->accounted_unknown = 0;
      pair.second->active_bytes = 0;
    }
    {
      std::unique_lock<std::shared_mutex> lock(state_->mutex);
      for (auto& pair : entries) state_->files.erase(pair.first);
      state_->journals.erase(d);
      state_->loaded.erase(d);
    }
    {
      std::lock_guard<std::mutex> lock(state_->remote_dir_mutex);
      state_->remote_dirs.erase(d);
    }
    auto clean = local_->DeleteFile(d + "/" + kJournal, io, dbg);
    if (!clean.ok() && !Missing(clean)) return clean;
    auto s = target()->DeleteDir(d, io, dbg);
    auto ls = local_->DeleteDir(d, io, dbg);
    if (!s.ok() && !Missing(s)) return s;
    return Missing(ls) ? IOStatus::OK() : ls;
  }
  IOStatus NewDirectory(const std::string& d, const IOOptions& io,
                        std::unique_ptr<FSDirectory>* out,
                        IODebugContext* dbg) override {
    std::unique_ptr<FSDirectory> a, b;
    auto s = target()->NewDirectory(d, io, &a, dbg);
    if (s.ok()) s = local_->NewDirectory(d, io, &b, dbg);
    if (s.ok()) out->reset(new TieredDirectory(std::move(a), std::move(b)));
    return s;
  }

  IOStatus Move(const std::string& f, bool to_remote, SstTransferResult* result,
                const IOOptions& io, IODebugContext* dbg) {
    *result = {};
    if (!EndsWith(f, ".sst") && !EndsWith(f, ".ldb"))
      return IOStatus::InvalidArgument("completed SST required", f);
    SstOperationLocks operation({f});
    auto e = Find(f);
    if (!e) return Unknown(f);
    CopyKind current;
    bool writing = false;
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      if (!e->valid) return Unknown(f);
      current = e->current;
      writing = e->writing.load(std::memory_order_acquire);
    }
    if (!to_remote) {
      // A remote SST has exactly one durable medium. It is never pulled back
      // to a node-local copy, even if a stale local file still exists.
      if (current == Remote) {
        return IOStatus::NotSupported(
            "remote SST placement is irreversible", f);
      }
      if (writing)
        return IOStatus::Busy("SST output is not complete", f);
      auto s = Clean(e, io, dbg);
      Fill(e, result);
      return s;
    }
    if (current == Remote) {
      if (writing)
        return IOStatus::Busy("SST output is not complete", f);
      auto s = Clean(e, io, dbg);
      Fill(e, result);
      return s;
    }
    auto source = e->copies[current];
    auto destination = e->copies[Remote];
    if (source->fs == destination->fs && source->path == destination->path) {
      Fill(e, result);
      return IOStatus::NotSupported(
          "source and target SST payload are identical");
    }
    if (writing) return IOStatus::Busy("SST output is not complete", f);
    uint64_t size = 0;
    auto s = Size(e, source, &size, io, dbg);
    if (!s.ok()) return s;
    const bool destination_usable = destination->ready;
    if (!destination_usable) {
      {
        bool created = false;
        s = Copy(source->fs.get(), source->path, destination->fs.get(),
                 destination->path, size, result, io, dbg, &created);
        if (created) {
          std::lock_guard<std::mutex> lock(e->mutex);
          destination->present = true;
          destination->retired.store(true);
          ReaccountLocked(e);
        }
      }
      if (!s.ok() && Missing(s)) {
        // The route selected a physical copy that has disappeared (local disk
        // loss, stale journal, or a partially copied migration). Adopt the
        // surviving copy and retry only if it is not already the destination.
        std::shared_ptr<StorageCopy> recovered;
        auto rs = RecoverMissingCopy(e, source, io, dbg, &recovered);
        if (rs.IsCorruption()) {
          Fill(e, result);
          return rs;
        }
        if (rs.ok()) {
          CopyKind now;
          {
            std::lock_guard<std::mutex> lock(e->mutex);
            now = e->current;
          }
          if ((to_remote && now == Remote) ||
              (!to_remote && now == destination->kind)) {
            Fill(e, result);
            return IOStatus::OK();
          }
          source = e->copies[now];
          size = 0;
          s = Size(e, source, &size, io, dbg);
          if (s.ok() && source->fs == destination->fs &&
              source->path == destination->path) {
            s = IOStatus::NotSupported(
                "source and target SST payload are identical");
          }
          if (s.ok()) {
            bool created = false;
            s = Copy(source->fs.get(), source->path, destination->fs.get(),
                     destination->path, size, result, io, dbg, &created);
            if (created) {
              std::lock_guard<std::mutex> lock(e->mutex);
              destination->present = true;
              destination->retired.store(true);
              ReaccountLocked(e);
            }
          }
        }
      }
      if (!s.ok()) {
        Fill(e, result);
        return s;
      }
      std::lock_guard<std::mutex> lock(e->mutex);
      destination->ready = destination->present = true;
      ReaccountLocked(e);
    }
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      destination->ready = destination->present = true;
    }
    unsigned retired = 0;
    for (auto& c : e->copies)
      if (c->kind != Remote && c->present)
        retired |= 1U << c->kind;
    // One local metadata commit is the only publication boundary. The
    // target has already acknowledged Sync/Close; no target listing, HEAD or
    // readback.
    s = Persist(e, Remote, retired, false, true, io, dbg);
    if (!s.ok()) {
      // Sync/Close errors do not prove that the publication record is absent
      // on disk. Recovery may select this fully acknowledged target. Keep it
      // protected from cleanup while the in-memory route still uses source.
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        destination->retired.store(false, std::memory_order_release);
      }
      Fill(e, result);
      return s;
    }
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      e->current = Remote;
      e->override_metadata = true;
      e->provisional = false;
      destination->retired.store(false, std::memory_order_release);
      for (auto& c : e->copies)
        if (c != destination && c->present)
          c->retired.store(true, std::memory_order_release);
      ReaccountLocked(e);
    }
    s = Clean(e, io, dbg);
    Fill(e, result);
    return s;
  }
  IOStatus Stage(const std::string& f, SstTransferResult* result,
                 const IOOptions& io, IODebugContext* dbg) {
    (void)io;
    (void)dbg;
    *result = {};
    if (!EndsWith(f, ".sst") && !EndsWith(f, ".ldb"))
      return IOStatus::InvalidArgument("completed SST required", f);
    // Prefetching a remote SST into local storage would create a second
    // durable copy and violate the irreversible remote placement contract.
    return IOStatus::NotSupported(
        "remote SST placement is irreversible; local staging is disabled", f);
  }
  IOStatus Retry(const std::string& f, SstTransferResult* result) {
    SstOperationLocks operation({f});
    auto e = Find(f);
    if (!e) return Unknown(f);
    auto s = Clean(e, IOOptions(), nullptr);
    Fill(e, result);
    return s;
  }

 private:
  void FinishLocalWrite() {
    if (local_writers_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      std::lock_guard<std::mutex> lock(writer_wait_mutex_);
      writer_wait_cv_.notify_all();
    }
  }
  // Called with e->mutex held exactly once for every local output admitted by
  // NewWritableFile, whether it completes through Register, is aborted through
  // DeleteFile/DeleteDir, or fails before a writer is returned.
  void ReleaseLocalWriteLocked(const std::shared_ptr<Entry>& e) {
    if (!e->writing.exchange(false, std::memory_order_acq_rel)) return;
    const bool counted = e->writer_counted;
    e->writer_counted = false;
    if (e->scope) e->scope->pending_local.fetch_sub(1, std::memory_order_acq_rel);
    auto owner = std::static_pointer_cast<TieredSstFileSystem>(
        e->writing_owner.lock());
    e->writing_owner.reset();
    if (owner && counted) owner->FinishLocalWrite();
  }
  // Scope binding also accounts recovered journal entries before the first
  // new output. The independent mutex avoids entry/routing-map lock inversion.
  void BindScopeLocked(const std::shared_ptr<Entry>& e,
                       const std::string& scope) {
    if (e->scope && e->budget_scope == scope) return;
    std::shared_ptr<ScopeState> slot;
    {
      std::lock_guard<std::mutex> lock(state_->scope_mutex);
      auto& entry = state_->scopes[scope];
      if (!entry) entry = std::make_shared<ScopeState>();
      slot = entry;
    }
    if (e->scope) {
      e->scope->bytes.fetch_sub(e->active_bytes, std::memory_order_relaxed);
      e->scope->physical_bytes.fetch_sub(e->accounted_bytes,
                                         std::memory_order_relaxed);
    }
    e->budget_scope = scope;
    e->scope = std::move(slot);
    e->scope->bytes.fetch_add(e->active_bytes, std::memory_order_relaxed);
    e->scope->physical_bytes.fetch_add(e->accounted_bytes,
                                       std::memory_order_relaxed);
  }
  void MarkRemoteDirectory(const std::string& name) {
    if (name.empty()) return;
    const auto dir = Parent(name);
    std::lock_guard<std::mutex> lock(state_->remote_dir_mutex);
    state_->remote_dirs.insert(dir);
  }
  bool RemoteDirectoryMayExist(const std::string& dir) const {
    std::lock_guard<std::mutex> lock(state_->remote_dir_mutex);
    return state_->remote_dirs.count(dir) != 0;
  }
  static bool PathContains(const std::string& parent,
                           const std::string& child) {
    if (parent.empty() || parent.size() > child.size()) return false;
    if (child.compare(0, parent.size(), parent) != 0) return false;
    return parent.size() == child.size() || parent == "/" ||
           child[parent.size()] == '/';
  }
  // Only a registered CF path other than the DB/WAL directories can avoid the
  // target listing. Metadata directories are always merged.
  bool AllLocalSstDirectory(const std::string& dir) const {
    if (db_dir_.empty() || PathContains(dir, db_dir_) ||
        PathContains(dir, wal_dir_))
      return false;
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      // Without a loaded local directory there is no proof that the target
      // is free of historical remote SSTs; fall back to merging it.
      if (state_->loaded.count(dir) == 0) return false;
    }
    std::lock_guard<std::mutex> lock(state_->remote_dir_mutex);
    return state_->sst_dirs.count(dir) != 0;
  }
  // Called with this entry locked. Each identity owns its accounting delta,
  // so repeated recovery/cache registration cannot double-count a file.
  void ReaccountLocked(const std::shared_ptr<Entry>& e) {
    uint64_t bytes = 0, unknown = 0;
    bool has_remote = e->valid && e->current == Remote;
    for (auto kind : {Local, Alias}) {
      if (e->copies[kind]->present) {
        if (e->size_known)
          bytes += e->size;
        else
          ++unknown;
      }
    }
    if (e->copies[Remote]->present) has_remote = true;
    if (has_remote) MarkRemoteDirectory(e->name);
    if (e->stage_ready) {
      if (e->size_known)
        bytes += e->size;
      else
        ++unknown;
    }
    uint64_t active = 0;
    if (e->valid && e->current != Remote && e->size_known &&
        e->copies[e->current]->present) {
      active = e->size;
    }
    if (e->scope) {
      if (active > e->active_bytes)
        e->scope->bytes.fetch_add(active - e->active_bytes,
                                  std::memory_order_relaxed);
      else if (active < e->active_bytes)
        e->scope->bytes.fetch_sub(e->active_bytes - active,
                                  std::memory_order_relaxed);
      if (bytes > e->accounted_bytes)
        e->scope->physical_bytes.fetch_add(bytes - e->accounted_bytes,
                                           std::memory_order_relaxed);
      else if (bytes < e->accounted_bytes)
        e->scope->physical_bytes.fetch_sub(e->accounted_bytes - bytes,
                                           std::memory_order_relaxed);
    }
    if (bytes > e->accounted_bytes) {
      const auto delta = bytes - e->accounted_bytes;
      const auto current =
          state_->local_bytes.fetch_add(delta, std::memory_order_relaxed) +
          delta;
      auto peak = state_->local_peak.load(std::memory_order_relaxed);
      while (peak < current && !state_->local_peak.compare_exchange_weak(
                                   peak, current, std::memory_order_relaxed)) {
      }
    } else if (bytes < e->accounted_bytes)
      state_->local_bytes.fetch_sub(e->accounted_bytes - bytes,
                                    std::memory_order_relaxed);
    if (unknown > e->accounted_unknown)
      state_->local_unknown.fetch_add(unknown - e->accounted_unknown,
                                      std::memory_order_relaxed);
    else if (unknown < e->accounted_unknown)
      state_->local_unknown.fetch_sub(e->accounted_unknown - unknown,
                                      std::memory_order_relaxed);
    e->accounted_bytes = bytes;
    e->accounted_unknown = unknown;
    e->active_bytes = active;
    // Once active local bytes fall below the budget, capacity is reset and
    // local outputs may resume. A completed drain is the normal reset point;
    // this also covers deletion/reclamation without any blocking state.
    if (e->scope && !e->scope->draining.load(std::memory_order_relaxed) &&
        e->scope->remote_only.load(std::memory_order_relaxed)) {
      const auto budget = e->scope->budget.load(std::memory_order_relaxed);
      if (budget == 0 || e->scope->bytes.load(std::memory_order_relaxed) <
                             budget) {
        e->scope->remote_only.store(false, std::memory_order_release);
        NotifyDrainWaiters();
      }
    }
  }
  void NotifyDrainWaiters() {
    std::lock_guard<std::mutex> lock(state_->drain_mutex);
    state_->drain_cv.notify_all();
  }
  // Starts one background drain per scope. The check and state transition are
  // atomics; no routing/file lock is taken on the admission path.
  void MaybeStartDrain(const std::shared_ptr<ScopeState>& scope) {
    if (!scope) return;
    if (scope->budget.load(std::memory_order_acquire) == 0 ||
        local_.get() == target()) {
      scope->remote_only.store(false, std::memory_order_release);
      NotifyDrainWaiters();
      return;
    }
    bool expected = false;
    if (!scope->draining.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel)) {
      scope->remote_only.store(true, std::memory_order_release);
      return;
    }
    scope->remote_only.store(true, std::memory_order_release);
    auto self = shared_from_this();
    try {
      std::thread([self, scope] { self->DrainScope(scope); }).detach();
    } catch (...) {
      scope->draining.store(false, std::memory_order_release);
      scope->failed_transfers.fetch_add(1, std::memory_order_relaxed);
      NotifyDrainWaiters();
    }
  }
  // Copy every currently local SST of the scope to the original backend.
  // Files are copied concurrently; per-SST lifecycle locks remain the only
  // synchronization. The loop rescans after each batch so outputs that were
  // already in flight when capacity was reached are included after their
  // registration completes.
  void DrainScope(std::shared_ptr<ScopeState> scope) {
    unsigned backoff_ms = 1;
    for (;;) {
      std::vector<std::shared_ptr<Entry>> local;
      {
        std::shared_lock<std::shared_mutex> lock(state_->mutex);
        for (const auto& item : state_->files) {
          const auto& e = item.second;
          std::lock_guard<std::mutex> entry_lock(e->mutex);
          if (!e->valid || e->current == Remote || e->scope != scope ||
              !e->size_known ||
              e->writing.load(std::memory_order_acquire))
            continue;
          local.push_back(e);
        }
      }
      if (local.empty() &&
          scope->pending_local.load(std::memory_order_acquire) == 0) {
        break;
      }
      if (local.empty()) {
        // A local output is still being written or registered. Wait for the
        // registration signal instead of copying a partial SST.
        std::unique_lock<std::mutex> lock(state_->drain_mutex);
        state_->drain_cv.wait_for(lock, std::chrono::milliseconds(10));
        continue;
      }
      std::atomic<size_t> next{0};
      std::atomic<unsigned> failed{0};
      const size_t workers = std::min<size_t>(8, local.size());
      std::vector<std::thread> threads;
      threads.reserve(workers);
      for (size_t worker = 0; worker < workers; ++worker) {
        threads.emplace_back([this, &local, &next, &failed] {
          for (;;) {
            const size_t index = next.fetch_add(1, std::memory_order_relaxed);
            if (index >= local.size()) break;
            auto entry = local[index];
            std::string name;
            {
              std::lock_guard<std::mutex> entry_lock(entry->mutex);
              if (!entry->valid || entry->current == Remote) continue;
              name = entry->name;
            }
            SstTransferResult result;
            auto s = Move(name, true, &result, IOOptions(), nullptr);
            if (!s.ok() && !s.IsNotFound())
              failed.fetch_add(1, std::memory_order_relaxed);
          }
        });
      }
      for (auto& thread : threads) thread.join();
      if (failed.load(std::memory_order_relaxed) != 0) {
        scope->failed_transfers.fetch_add(failed.load(std::memory_order_relaxed),
                                          std::memory_order_relaxed);
        std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
        backoff_ms = std::min<unsigned>(1000, backoff_ms * 2);
      } else {
        backoff_ms = 1;
      }
    }
    const uint64_t budget = scope->budget.load(std::memory_order_acquire);
    if (budget == 0 ||
        scope->bytes.load(std::memory_order_acquire) < budget) {
      scope->remote_only.store(false, std::memory_order_release);
    }
    scope->draining.store(false, std::memory_order_release);
    scope->completed_drains.fetch_add(1, std::memory_order_relaxed);
    NotifyDrainWaiters();
  }
  void FillDrainStatus(const std::string& scope_name,
                       SstDrainStatus* status) const {
    *status = {};
    status->local_bytes = state_->local_bytes.load(std::memory_order_relaxed);
    status->local_peak_bytes =
        state_->local_peak.load(std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(state_->scope_mutex);
    auto include = [&](const std::shared_ptr<ScopeState>& scope) {
      if (!scope) return;
      status->draining |= scope->draining.load(std::memory_order_relaxed);
      status->remote_only |= scope->remote_only.load(std::memory_order_relaxed);
      status->active_bytes +=
          scope->bytes.load(std::memory_order_relaxed);
      status->completed_drains +=
          scope->completed_drains.load(std::memory_order_relaxed);
      status->failed_transfers +=
          scope->failed_transfers.load(std::memory_order_relaxed);
    };
    if (scope_name.empty()) {
      for (const auto& item : state_->scopes) include(item.second);
    } else {
      auto found = state_->scopes.find(scope_name);
      if (found != state_->scopes.end()) {
        include(found->second);
        status->local_bytes =
            found->second->physical_bytes.load(std::memory_order_relaxed);
        status->active_bytes =
            found->second->bytes.load(std::memory_order_relaxed);
      }
    }
  }
  bool AnyDraining(const std::string& scope_name) const {
    std::lock_guard<std::mutex> lock(state_->scope_mutex);
    if (!scope_name.empty()) {
      auto found = state_->scopes.find(scope_name);
      return found != state_->scopes.end() &&
             found->second->draining.load(std::memory_order_relaxed);
    }
    for (const auto& item : state_->scopes)
      if (item.second->draining.load(std::memory_order_relaxed)) return true;
    return false;
  }
  IOStatus WaitDrain(const std::string& scope_name, uint64_t timeout_ms,
                     SstDrainStatus* status) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    std::unique_lock<std::mutex> lock(state_->drain_mutex);
    for (;;) {
      if (!AnyDraining(scope_name)) {
        lock.unlock();
        FillDrainStatus(scope_name, status);
        return IOStatus::OK();
      }
      if (timeout_ms == 0) {
        lock.unlock();
        FillDrainStatus(scope_name, status);
        return IOStatus::TimedOut("SST capacity migration still running");
      }
      if (state_->drain_cv.wait_until(lock, deadline) ==
          std::cv_status::timeout) {
        lock.unlock();
        FillDrainStatus(scope_name, status);
        return IOStatus::TimedOut("SST capacity migration still running");
      }
    }
  }
  static std::string Physical(const std::string& f, CopyKind kind) {
    return kind == Alias ? f + kAlias : f;
  }
  static IOStatus Unknown(const std::string&) {
    // Preserve both the logical NotFound contract and RocksDB's missing-path
    // recovery handling (legacy .ldb fallback and corruption reporting).
    return IOStatus::NotFound(IOStatus::kPathNotFound);
  }
  std::shared_ptr<Entry> Find(const std::string& f) {
    std::string normalized;
    const auto& key = PathKeyView(f, &normalized);
    std::shared_lock<std::shared_mutex> lock(state_->mutex);
    auto i = state_->files.find(key);
    return i == state_->files.end() ? nullptr : i->second;
  }
  std::shared_ptr<Entry> Ensure(const std::string& f) {
    std::string normalized;
    const auto& key = PathKeyView(f, &normalized);
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      auto i = state_->files.find(key);
      if (i != state_->files.end()) return i->second;
    }
    std::unique_lock<std::shared_mutex> lock(state_->mutex);
    auto& e = state_->files[key];
    if (!e) {
      e = std::make_shared<Entry>();
      e->name = key;
      for (auto kind : {Remote, Local, Alias}) {
        auto c = std::make_shared<StorageCopy>();
        c->kind = kind;
        c->fs = kind == Remote ? target_ : local_;
        c->path = Physical(key, kind);
        e->copies[kind] = c;
      }
    }
    return e;
  }
  void RegisterIfAbsent(const std::string& f, CopyKind kind) {
    auto e = Ensure(f);
    std::lock_guard<std::mutex> lock(e->mutex);
    if (!e->valid && !e->override_metadata) {
      e->current = kind;
      e->copies[kind]->ready = e->copies[kind]->present = true;
      e->valid = true;
      // Directory listings are observations, not durable placement. A later
      // MANIFEST registration can correct this route.
      e->provisional = true;
      ReaccountLocked(e);
    }
  }
  // First access to an SST that has no routing entry (for example a MANIFEST
  // copied without its local placement journal, or a direct FS user). Probe
  // once and remember a provisional route. A later MANIFEST registration may
  // correct it; ordinary reads after this call use the cached route.
  IOStatus DiscoverAndPin(const std::string& f, const FileOptions& fo,
                          IODebugContext* dbg,
                          std::shared_ptr<StorageCopy>* out,
                          std::shared_ptr<void>* pin) {
    SstOperationLocks operation({f});
    return DiscoverAndPinLocked(f, fo, dbg, out, pin);
  }
  // Caller already holds SstOperationLocks for f. Kept separate so LinkFile can
  // discover a source without recursively locking the same SST lifecycle mutex.
  IOStatus DiscoverAndPinLocked(const std::string& f, const FileOptions& fo,
                                IODebugContext* dbg,
                                std::shared_ptr<StorageCopy>* out,
                                std::shared_ptr<void>* pin) {
    auto e = Find(f);
    if (e) {
      auto s = Pin(f, out, pin);
      if (s.ok()) return s;
    } else {
      e = Ensure(f);
    }
    IOStatus first_error;
    CopyKind order[3] = {Remote, Local, Alias};
    for (auto kind : order) {
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        if (e->valid && e->copies[e->current]->ready) break;
      }
      auto copy = e->copies[kind];
      uint64_t size = 0;
      auto s = copy->fs->GetFileSize(copy->path, fo.io_options, &size, dbg);
      if (!s.ok()) {
        if (!Missing(s) && first_error.ok()) first_error = s;
        continue;
      }
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        if (!e->valid || !e->copies[e->current]->ready) {
          copy->ready = copy->present = true;
          e->current = kind;
          e->valid = true;
          e->provisional = true;
          e->size = size;
          e->size_known = true;
          ReaccountLocked(e);
        }
      }
      return Pin(f, out, pin);
    }
    return first_error.ok() ? Unknown(f) : first_error;
  }
  // The active copy of this identity is physically absent. Probe the other
  // medium and adopt it if the immutable size matches. The caller holds the
  // per-SST lifecycle lock; a successful switch is published through the same
  // journal used by explicit transfers. Journal failure is not fatal for the
  // current process: the route is valid in memory, and the old journal entry
  // will simply make the next open probe again.
  IOStatus RecoverMissingCopy(const std::shared_ptr<Entry>& e,
                              const std::shared_ptr<StorageCopy>& failed,
                              const IOOptions& io, IODebugContext* dbg,
                              std::shared_ptr<StorageCopy>* current) {
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      if (!e->valid) return Unknown(e->name);
      if (e->copies[e->current] != failed) {
        *current = e->copies[e->current];
        return IOStatus::OK();
      }
      if (e->writing.load(std::memory_order_acquire))
        return IOStatus::Busy("SST output is not complete", e->name);
    }
    // Remote placement is irreversible. A missing remote object is a real
    // data-loss error and must never be masked by a stale local copy.
    if (failed->kind == Remote) {
      return IOStatus::NotFound(IOStatus::kPathNotFound);
    }
    std::array<CopyKind, 1> order{Remote};
    size_t count = 1;
    bool mismatch = false;
    for (size_t i = 0; i < count; ++i) {
      auto copy = e->copies[order[i]];
      if (copy->fs == failed->fs && copy->path == failed->path) continue;
      uint64_t size = 0;
      auto s = copy->fs->GetFileSize(copy->path, io, &size, dbg);
      if (!s.ok()) continue;
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        if (!e->valid) return Unknown(e->name);
        if (e->copies[e->current] != failed) {
          *current = e->copies[e->current];
          return IOStatus::OK();
        }
        if (e->writing.load(std::memory_order_acquire))
          return IOStatus::Busy("SST output is not complete", e->name);
        if (e->size_known && e->size != size) {
          // An immutable identity with a different length is corruption, not
          // a usable fallback. Keep probing in case another copy matches.
          mismatch = true;
          continue;
        }
        copy->ready = copy->present = true;
        copy->retired.store(false, std::memory_order_release);
        failed->ready = failed->present = false;
        failed->retired.store(false, std::memory_order_release);
        e->current = copy->kind;
        e->size = size;
        e->size_known = true;
        e->provisional = false;
        // The physical route is now newer than the MANIFEST. Do not let a
        // later registration of the old placement undo it in this process.
        e->override_metadata = true;
        ReaccountLocked(e);
        *current = copy;
      }
      auto persisted = Persist(e, copy->kind, Retired(e), false, true, io, dbg);
      persisted.PermitUncheckedError();
      return IOStatus::OK();
    }
    if (mismatch) {
      return IOStatus::Corruption("SST fallback copy has a different size",
                                  e->name);
    }
    return IOStatus::NotFound(IOStatus::kPathNotFound);
  }
  IOStatus RecoverAndPin(const std::string& f,
                         const std::shared_ptr<StorageCopy>& failed,
                         const IOOptions& io, IODebugContext* dbg,
                         std::shared_ptr<StorageCopy>* out,
                         std::shared_ptr<void>* pin) {
    {
      SstOperationLocks operation({f});
      auto e = Find(f);
      if (!e) return Unknown(f);
      std::shared_ptr<StorageCopy> current;
      auto s = RecoverMissingCopy(e, failed, io, dbg, &current);
      if (!s.ok()) return s;
    }
    return Pin(f, out, pin);
  }
  // Caller already holds SstOperationLocks for f.
  IOStatus RecoverAndPinLocked(const std::string& f,
                               const std::shared_ptr<StorageCopy>& failed,
                               const IOOptions& io, IODebugContext* dbg,
                               std::shared_ptr<StorageCopy>* out,
                               std::shared_ptr<void>* pin) {
    auto e = Find(f);
    if (!e) return Unknown(f);
    std::shared_ptr<StorageCopy> current;
    auto s = RecoverMissingCopy(e, failed, io, dbg, &current);
    if (!s.ok()) return s;
    return Pin(f, out, pin);
  }
  IOStatus Pin(const std::string& f, std::shared_ptr<StorageCopy>* out,
               std::shared_ptr<void>* pin) {
    auto e = Find(f);
    if (!e) return Unknown(f);
    std::lock_guard<std::mutex> lock(e->mutex);
    if (!e->valid) return Unknown(f);
    auto c = e->copies[e->current];
    if (!c->ready) return Unknown(f);
    *pin = c->readers.lock();
    if (!*pin) {
      auto lease = std::make_shared<ReaderLease>();
      lease->copy = c;
      lease->self = lease;
      lease->release = [owner = shared_from_this(), e, c](
                           std::weak_ptr<void> self) {
        owner->ReleaseReader(e, c, std::move(self));
      };
      *pin = lease;
      c->readers = lease;
    }
    *out = c;
    return IOStatus::OK();
  }
  void ReleaseReader(const std::shared_ptr<Entry>& e,
                     const std::shared_ptr<StorageCopy>& copy,
                     std::weak_ptr<void> self) {
    std::string name;
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      const bool is_current =
          !copy->readers.owner_before(self) &&
          !self.owner_before(copy->readers);
      if (!is_current) return;
      // ReaderLease is still inside its destructor, so its control block has
      // not expired yet. Clear the token before scheduling cleanup and only
      // for the lease that actually owned the current reader slot. A newer
      // concurrent lease remains authoritative and will schedule its own
      // cleanup when it is released.
      copy->readers.reset();
      name = e->name;
    }
    SstOperationLocks operation({name});
    // The lease is being destroyed on the reader close path. The token was
    // cleared above, so cleanup is now safe and deterministic; retain the
    // asynchronous retry only for backend deletion failures.
    auto s = Clean(e, IOOptions(), nullptr);
    if (!s.ok()) Schedule(e);
  }
  void Schedule(const std::shared_ptr<Entry>& e) {
    struct Job {
      std::shared_ptr<TieredSstFileSystem> fs;
      std::shared_ptr<Entry> entry;
    };
    auto* job = new Job{shared_from_this(), e};
    Env::Default()->Schedule(
        [](void* p) {
          std::unique_ptr<Job> j(static_cast<Job*>(p));
          std::string name;
          {
            std::lock_guard<std::mutex> lock(j->entry->mutex);
            name = j->entry->name;
          }
          SstOperationLocks operation({name});
          auto s = j->fs->Clean(j->entry, IOOptions(), nullptr);
          s.PermitUncheckedError();
        },
        job);
  }
  unsigned Retired(const std::shared_ptr<Entry>& e) {
    std::lock_guard<std::mutex> lock(e->mutex);
    unsigned bits = 0;
    for (auto& c : e->copies)
      if (c->present && c->retired.load()) bits |= 1U << c->kind;
    return bits;
  }
  void Fill(const std::shared_ptr<Entry>& e, SstTransferResult* out) {
    std::lock_guard<std::mutex> lock(e->mutex);
    out->active_placement = e->current == Remote ? SstFilePlacement::kRemote
                                                 : SstFilePlacement::kLocal;
    out->local_copy_retained = false;
    out->source_cleanup_pending = false;
    for (auto& c : e->copies)
      if (c->present && c->retired.load()) {
        out->source_cleanup_pending = true;
        if (c->kind != Remote) out->local_copy_retained = true;
      }
  }
  IOStatus Clean(const std::shared_ptr<Entry>& e, const IOOptions& io,
                 IODebugContext* dbg) {
    if (e->cancelled.load()) return IOStatus::OK();
    for (auto kind : {Local, Alias, Remote}) {
      auto c = e->copies[kind];
      bool remove = false;
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        remove = c->present && c->retired.load() && c->readers.expired();
        // OBS DeleteFile can unlink the local canonical cache name too.
        if (kind == Remote &&
            ((!e->copies[Local]->readers.expired()) ||
             (e->valid && e->current == Local)))
          remove = false;
      }
      if (!remove) continue;
      auto s = c->fs->DeleteFile(c->path, io, dbg);
      if (!s.ok() && !Missing(s)) return s;
      {
        std::lock_guard<std::mutex> lock(e->mutex);
        c->ready = c->present = false;
        c->retired.store(false);
        ReaccountLocked(e);
      }
    }
    if (!e->valid) {
      if (e->stage_ready) {
        auto s = local_->DeleteFile(e->name + kStage, io, dbg);
        if (!s.ok() && !Missing(s)) return s;
        std::lock_guard<std::mutex> lock(e->mutex);
        e->stage_ready = false;
        ReaccountLocked(e);
      }
    }
    return IOStatus::OK();
  }
  IOStatus Size(const std::shared_ptr<Entry>& e,
                const std::shared_ptr<StorageCopy>& source, uint64_t* size,
                const IOOptions& io, IODebugContext* dbg) {
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      if (e->size_known) {
        *size = e->size;
        return IOStatus::OK();
      }
    }
    auto s = source->fs->GetFileSize(source->path, io, size, dbg);
    if (s.ok()) {
      std::lock_guard<std::mutex> lock(e->mutex);
      e->size = *size;
      e->size_known = true;
      ReaccountLocked(e);
    }
    return s;
  }
  IOStatus SyncLocalDirectory(const std::string& dir, const IOOptions& io,
                              IODebugContext* dbg) {
    std::unique_ptr<FSDirectory> directory;
    auto s = local_->NewDirectory(dir, io, &directory, dbg);
    return s.ok() ? directory->Fsync(io, dbg) : s;
  }
  static IOStatus Copy(FileSystem* from, const std::string& source,
                       FileSystem* to, const std::string& destination,
                       uint64_t size, SstTransferResult* out,
                       const IOOptions& io, IODebugContext* dbg,
                       bool* created = nullptr) {
    FileOptions fo;
    fo.io_options = io;
    std::unique_ptr<FSSequentialFile> input;
    auto s = from->NewSequentialFile(source, fo, &input, dbg);
    if (!s.ok()) return s;
    std::unique_ptr<FSWritableFile> output;
    s = to->NewWritableFile(destination, fo, &output, dbg);
    if (!s.ok()) return s;
    if (created) *created = true;
    const auto buffer_size =
        static_cast<size_t>(std::min<uint64_t>(size, 1U << 20));
    std::unique_ptr<char[]> scratch(new char[buffer_size]);
    while (s.ok() && out->bytes_copied < size) {
      auto n = static_cast<size_t>(
          std::min<uint64_t>(buffer_size, size - out->bytes_copied));
      Slice data;
      s = input->Read(n, io, &data, scratch.get(), dbg);
      if (!s.ok()) break;
      if (data.empty() || data.size() > n) {
        s = IOStatus::Corruption("short SST source", source);
        break;
      }
      s = output->Append(data, io, dbg);
      if (s.ok()) {
        out->bytes_copied += data.size();
      }
    }
    if (s.ok()) s = output->Sync(io, dbg);
    auto close = output->Close(io, dbg);
    if (s.ok())
      s = close;
    else
      close.PermitUncheckedError();
    return s;
  }
  std::shared_ptr<Journal> JournalFor(const std::string& dir) {
    std::unique_lock<std::shared_mutex> lock(state_->mutex);
    auto& j = state_->journals[dir];
    if (!j) j = std::make_shared<Journal>();
    return j;
  }
  IOStatus Persist(const std::shared_ptr<Entry>& e, CopyKind kind,
                   unsigned retired, bool deleted, bool sync,
                   const IOOptions& io, IODebugContext* dbg) {
    std::string payload;
    PutLengthPrefixedSlice(&payload, Basename(e->name));
    payload.push_back(static_cast<char>(kind));
    payload.push_back(static_cast<char>(retired));
    payload.push_back(deleted ? 1 : 0);
    {
      std::lock_guard<std::mutex> lock(e->mutex);
      payload.push_back(e->size_known ? 1 : 0);
      PutFixed64(&payload, e->size);
      payload.push_back(e->stage_ready ? 1 : 0);
      if (!e->budget_scope.empty())
        PutLengthPrefixedSlice(&payload, e->budget_scope);
    }
    std::string frame;
    PutFixed32(&frame, static_cast<uint32_t>(payload.size()));
    frame += payload;
    PutFixed32(&frame, crc32c::Value(payload.data(), payload.size()));
    auto dir = Parent(e->name);
    auto journal = JournalFor(dir);
    std::lock_guard<std::mutex> lock(journal->mutex);
    IOStatus s;
    bool created = false;
    if (!journal->writer) {
      FileOptions fo;
      if (journal->exists) {
        s = local_->ReopenWritableFile(ChildPath(dir, kJournal), fo,
                                       &journal->writer, dbg);
      } else {
        s = local_->NewWritableFile(ChildPath(dir, kJournal), fo,
                                    &journal->writer, dbg);
        created = s.ok();
        journal->exists = s.ok();
      }
      if (!s.ok()) return s;
      if (journal->truncate_tail) {
        s = journal->writer->Truncate(journal->valid_size, io, dbg);
        if (!s.ok()) return s;
        journal->truncate_tail = false;
      }
    }
    s = journal->writer->Append(frame, io, dbg);
    if (s.ok())
      journal->valid_size += frame.size();
    else
      journal->truncate_tail = true;
    if (s.ok() && sync) s = journal->writer->Sync(io, dbg);
    if (s.ok() && created) {
      std::unique_ptr<FSDirectory> d;
      s = local_->NewDirectory(dir, io, &d, dbg);
      if (s.ok()) s = d->Fsync(io, dbg);
    }
    if (!s.ok()) {
      auto close = journal->writer->Close(io, dbg);
      close.PermitUncheckedError();
      journal->writer.reset();
    }
    return s;
  }
  IOStatus LoadDirectory(const std::string& directory) {
    const auto dir = DirectoryKey(directory);
    SstOperationLocks operation({dir});
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      if (state_->loaded.count(dir)) return IOStatus::OK();
    }
    std::vector<std::string> names;
    auto s = local_->GetChildren(dir, IOOptions(), &names, nullptr);
    if (Missing(s)) return IOStatus::OK();
    if (!s.ok()) return s;
    if (std::find(names.begin(), names.end(), kJournal) != names.end()) {
      std::unique_ptr<FSSequentialFile> input;
      s = local_->NewSequentialFile(ChildPath(dir, kJournal), FileOptions(),
                                    &input, nullptr);
      if (!s.ok()) return s;
      std::string bytes;
      std::vector<char> scratch(65536);
      for (;;) {
        Slice got;
        s = input->Read(scratch.size(), IOOptions(), &got, scratch.data(),
                        nullptr);
        if (!s.ok()) return s;
        bytes.append(got.data(), got.size());
        if (got.size() < scratch.size()) break;
      }
      size_t offset = 0;
      while (bytes.size() - offset >= 4) {
        auto n = DecodeFixed32(bytes.data() + offset);
        if (n > 65536)
          return IOStatus::Corruption("SST placement record too large");
        if (bytes.size() - offset < static_cast<size_t>(n) + 8) break;
        Slice payload(bytes.data() + offset + 4, n);
        auto expected = DecodeFixed32(bytes.data() + offset + 4 + n);
        if (crc32c::Value(payload.data(), payload.size()) != expected)
          return IOStatus::Corruption("SST placement metadata checksum");
        Slice name;
        if (!GetLengthPrefixedSlice(&payload, &name) || payload.size() < 13)
          return IOStatus::Corruption("SST placement metadata record");
        auto kind = static_cast<CopyKind>(payload[0]);
        // Bits above the three physical copy kinds are reserved; ignore them
        // when reading a journal written by an older copy-state format.
        auto retired = static_cast<unsigned char>(payload[1] & 7U);
        if (kind > Alias || retired > 7)
          return IOStatus::Corruption("SST placement metadata kind");
        auto f = ChildPath(dir, name.ToString());
        auto e = Ensure(f);
        std::lock_guard<std::mutex> lock(e->mutex);
        e->current = kind;
        e->valid = payload[2] == 0;
        e->override_metadata = true;
        e->provisional = false;
        e->size_known = payload[3] != 0;
        e->size = DecodeFixed64(payload.data() + 4);
        e->stage_ready = payload[12] != 0;
        payload.remove_prefix(13);
        if (!payload.empty()) {
          Slice scope;
          if (!GetLengthPrefixedSlice(&payload, &scope) || !payload.empty())
            return IOStatus::Corruption("SST placement budget scope");
          BindScopeLocked(e, scope.ToString());
        }
        for (auto& c : e->copies) {
          c->ready = e->valid && c->kind == kind;
          c->present = c->ready || (retired & (1U << c->kind));
          c->retired.store((retired & (1U << c->kind)) != 0);
        }
        ReaccountLocked(e);
        // Retired copies are best-effort cleanup candidates after recovery;
        // never use them as a transfer target without a fresh transfer.
        offset += n + 8;
      }
      auto journal = JournalFor(dir);
      journal->exists = true;
      journal->valid_size = offset;
      journal->truncate_tail = offset != bytes.size();
    }
    {
      std::unique_lock<std::shared_mutex> lock(state_->mutex);
      state_->loaded.insert(dir);
    }
    std::vector<std::shared_ptr<Entry>> cleanup;
    {
      std::shared_lock<std::shared_mutex> lock(state_->mutex);
      for (const auto& pair : state_->files)
        if (Parent(pair.first) == dir && Retired(pair.second))
          cleanup.push_back(pair.second);
    }
    // Finish replay cleanup while the caller's backend Env is still alive.
    // A background job retaining only this filesystem would not own legacy
    // Env adapters' raw target pointer after DB shutdown.
    for (const auto& entry : cleanup) {
      SstOperationLocks file_operation({entry->name});
      auto clean = Clean(entry, IOOptions(), nullptr);
      clean.PermitUncheckedError();  // Durable debt can be retried explicitly.
    }
    return IOStatus::OK();
  }
  void Relocate(const std::string& source, const std::string& destination) {
    const auto a = DirectoryKey(source);
    const auto b = DirectoryKey(destination);
    std::unique_lock<std::shared_mutex> lock(state_->mutex);
    std::vector<std::pair<std::string, std::shared_ptr<Entry>>> moved;
    for (auto i = state_->files.begin(); i != state_->files.end();)
      if (i->first.compare(0, a.size() + 1, a + "/") == 0) {
        auto e = i->second;
        auto name = b + i->first.substr(a.size());
        {
          std::lock_guard<std::mutex> el(e->mutex);
          e->name = name;
          for (auto& c : e->copies) c->path = Physical(name, c->kind);
        }
        moved.emplace_back(name, e);
        i = state_->files.erase(i);
      } else
        ++i;
    for (auto& pair : moved) state_->files.emplace(std::move(pair));
    auto j = state_->journals.find(a);
    if (j != state_->journals.end()) {
      state_->journals[b] = j->second;
      state_->journals.erase(j);
    }
    if (state_->loaded.erase(a)) state_->loaded.insert(b);
  }
  // Checkpoint barrier state is per wrapper because one DB owns one wrapper,
  // while RoutingState may be shared by several buckets of the same DN.
  std::shared_mutex admission_mutex_;
  bool remote_only_ = false;
  std::atomic<unsigned> local_writers_{0};
  std::mutex writer_wait_mutex_;
  std::condition_variable writer_wait_cv_;

  std::shared_ptr<FileSystem> local_;
  std::shared_ptr<RoutingState> state_;
  const std::string db_dir_;
  const std::string wal_dir_;
};
}  // namespace
std::shared_ptr<FileSystem> NewTieredSstFileSystem(
    const std::shared_ptr<FileSystem>& remote,
    const std::shared_ptr<FileSystem>& local, const std::string& db_dir,
    const std::string& wal_dir) {
  return std::make_shared<TieredSstFileSystem>(remote, local, db_dir, wal_dir);
}
namespace {
TieredSstFileSystem* Routed(FileSystem* fs) {
  return fs && std::strcmp(fs->Name(), "TieredSstFileSystem") == 0
             ? static_cast<TieredSstFileSystem*>(fs)
             : nullptr;
}
IOStatus Unsupported() {
  return IOStatus::NotSupported("SST transfer requires TieredSstFileSystem");
}
}  // namespace
IOStatus PushSstFileToRemote(FileSystem* fs, const std::string& f,
                             SstTransferResult* out, const IOOptions& io,
                             IODebugContext* dbg) {
  SstTransferResult ignored;
  if (!out) out = &ignored;
  *out = {};
  auto* routed = Routed(fs);
  return routed ? routed->Move(f, true, out, io, dbg) : Unsupported();
}
IOStatus PullSstFileToLocal(FileSystem* fs, const std::string& f,
                            SstTransferResult* out, const IOOptions& io,
                            IODebugContext* dbg) {
  SstTransferResult ignored;
  if (!out) out = &ignored;
  *out = {};
  auto* routed = Routed(fs);
  return routed ? routed->Move(f, false, out, io, dbg) : Unsupported();
}
IOStatus StageSstFileToLocal(FileSystem* fs, const std::string& f,
                             SstTransferResult* out, const IOOptions& io,
                             IODebugContext* dbg) {
  SstTransferResult ignored;
  if (!out) out = &ignored;
  *out = {};
  auto* routed = Routed(fs);
  return routed ? routed->Stage(f, out, io, dbg) : Unsupported();
}
IOStatus RetrySstTransferCleanup(FileSystem* fs, const std::string& f,
                                 SstTransferResult* out) {
  SstTransferResult ignored;
  if (!out) out = &ignored;
  auto* routed = Routed(fs);
  return routed ? routed->Retry(f, out) : Unsupported();
}
IOStatus RegisterSstFilePlacement(FileSystem* fs, const std::string& f,
                                  SstFilePlacement placement, uint64_t size,
                                  const std::string& scope) {
  auto* routed = Routed(fs);
  if (!routed)
    return placement == SstFilePlacement::kLocal ? Unsupported()
                                                 : IOStatus::OK();
  return routed->Register(f, placement, size, scope);
}
IOStatus GetSstFilePlacement(FileSystem* fs, const std::string& f,
                             SstFilePlacement* placement) {
  auto* routed = Routed(fs);
  if (!routed) {
    *placement = SstFilePlacement::kRemote;
    return IOStatus::OK();
  }
  return routed->Placement(f, placement);
}
IOStatus SetSstRemoteOnly(FileSystem* fs, bool remote_only) {
  auto* routed = Routed(fs);
  return routed ? routed->SetRemoteOnly(remote_only) : IOStatus::OK();
}
IOStatus MigrateLocalSstsToRemote(FileSystem* fs, uint64_t* migrated) {
  auto* routed = Routed(fs);
  if (routed) return routed->MigrateLocalSstsToRemote(migrated);
  if (migrated) *migrated = 0;
  return IOStatus::OK();
}
IOStatus GetLocalSstSpace(FileSystem* fs, const std::string& directory,
                          LocalSstSpace* space) {
  auto* routed = Routed(fs);
  return routed ? routed->LocalSpace(directory, space) : Unsupported();
}
IOStatus GetSstDrainStatus(FileSystem* fs, const std::string& budget_scope,
                           SstDrainStatus* status) {
  if (!status) return IOStatus::InvalidArgument("null drain status");
  auto* routed = Routed(fs);
  if (!routed) {
    *status = {};
    return IOStatus::OK();
  }
  return routed->DrainStatus(budget_scope, status);
}
IOStatus WaitForSstDrain(FileSystem* fs, const std::string& budget_scope,
                         uint64_t timeout_ms, SstDrainStatus* status) {
  SstDrainStatus ignored;
  if (!status) status = &ignored;
  auto* routed = Routed(fs);
  if (!routed) {
    *status = {};
    return IOStatus::OK();
  }
  return routed->WaitForDrain(budget_scope, timeout_ms, status);
}
}  // namespace ROCKSDB_NAMESPACE
