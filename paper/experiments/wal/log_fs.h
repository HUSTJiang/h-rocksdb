#pragma once

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"

// POSIX, ext4, fresh databases, no recycling, no SyncWAL, async writes.
// A/B: the same wrapper and default FS in both arms. Only the write method
// for newly created append logs changes. Keep all other file options intact.
class LogFS final : public ROCKSDB_NAMESPACE::FileSystemWrapper {
  using Context = ROCKSDB_NAMESPACE::IODebugContext;
  using Options = ROCKSDB_NAMESPACE::FileOptions;
  using File = ROCKSDB_NAMESPACE::FSWritableFile;
 public:
  explicit LogFS(bool map_log)
      : FileSystemWrapper(ROCKSDB_NAMESPACE::FileSystem::Default()), map_(map_log) {}

  const char* Name() const override { return "LogFS"; }

  Options OptimizeForLogWrite(const Options& options,
                              const ROCKSDB_NAMESPACE::DBOptions& db) const override {
    auto result = target()->OptimizeForLogWrite(options, db);
    if (result.use_direct_writes || result.use_mmap_writes ||
        db.recycle_log_file_num || db.allow_mmap_writes ||
        (map_ && (!result.allow_fallocate || db.manual_wal_flush))) {
      std::abort();
    }
    result.use_mmap_writes = map_;
    return result;
  }

  ROCKSDB_NAMESPACE::IOStatus NewWritableFile(
      const std::string& path, const Options& options,
      std::unique_ptr<File>* file, Context* debug) override {
    const bool wal = path.size() > 4 && path.compare(path.size()-4, 4, ".log") == 0;
    if (options.use_mmap_writes != (map_ && wal)) std::abort();
    auto s = target()->NewWritableFile(path, options, file, debug);
    if (wal && s.ok()) {
      // Both 8.1.1 builds expose concurrent SyncWAL on PosixWritableFile
      // only. Detect fallback here and independently check the shared mapping
      // in the abnormal-exit fixture.
      if ((*file)->IsSyncThreadSafe() == map_) std::abort();
      opened_.fetch_add(1, std::memory_order_relaxed);
    }
    return s;
  }

  void Report() const {
    const unsigned count = opened_.load(std::memory_order_relaxed);
    if (!count) std::abort();
    std::fprintf(stderr, "logfs mapped=%d opened=%u\n", int(map_), count);
  }

 private:
  bool map_;
  std::atomic<unsigned> opened_{0};
};
