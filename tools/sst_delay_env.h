// Benchmark-only SST latency/bandwidth model. This is not an OBS client.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include "rocksdb/env.h"
#include "rocksdb/file_system.h"

namespace ROCKSDB_NAMESPACE {
namespace sst_delay {

struct Config {
  uint64_t read_us = 0;
  uint64_t upload_us = 0;
  uint64_t bandwidth_mib = 0;  // Aggregate per direction; zero = unlimited.
  uint64_t cache_mib = 256;
  uint64_t chunk_kib = 1024;
  bool enabled() const { return read_us || upload_us || bandwidth_mib; }
};

struct Stats {
  uint64_t read_calls = 0, get_requests = 0, download_bytes = 0;
  uint64_t upload_requests = 0, upload_bytes = 0;
  uint64_t read_wait_us = 0, upload_wait_us = 0;
  uint64_t max_read_wait_us = 0, max_upload_wait_us = 0;
};

// Logical GET-range cache, separate from RocksDB's block cache. Only cache
// metadata is simulated; actual bytes remain in local backing files. Pending
// GETs can be shared by readers. The bounded LRU evicts completed GETs only.
// Newly uploaded SSTs do not implicitly warm this cache. Upload is charged
// once at Sync/Fsync/Close, not at each small Append. No HEAD/LIST/DELETE cost,
// retries, multipart overlap or asynchronous upload is modeled.
class State {
 public:
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;
  explicit State(Config config) : config_(config) {}

  uint64_t FileId(const std::string& path) {
    std::lock_guard<std::mutex> lock(mutex_);
    return files_.try_emplace(path, files_.size() + 1).first->second;
  }

  Time ReadReady(uint64_t file, uint64_t size, uint64_t offset, size_t length) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++stats_.read_calls;
    Time ready = Clock::now();
    if (length == 0 || offset >= size) return ready;
    const uint64_t chunk = config_.chunk_kib << 10;
    const uint64_t end = offset + std::min<uint64_t>(length, size - offset);
    for (uint64_t index = offset / chunk; index <= (end - 1) / chunk; ++index) {
      Key key{file, index};
      auto found = cache_.find(key);
      if (found == cache_.end()) {
        const uint64_t bytes = std::min(chunk, size - index * chunk);
        Time fetched = Reserve(bytes, config_.read_us, &download_next_);
        ++stats_.get_requests;
        stats_.download_bytes += bytes;
        lru_.push_front(key);
        found = cache_.emplace(key, Entry{fetched, lru_.begin()}).first;
      } else {
        lru_.splice(lru_.begin(), lru_, found->second.lru);
      }
      ready = std::max(ready, found->second.ready);
    }
    // In-flight entries can temporarily exceed capacity, bounded by current
    // requests. Avoid evicting them and charging duplicate concurrent GETs.
    const size_t capacity =
        std::max<uint64_t>(1, (config_.cache_mib << 20) / chunk);
    while (cache_.size() > capacity) {
      auto last = cache_.find(lru_.back());
      if (last->second.ready > Clock::now()) break;
      cache_.erase(last);
      lru_.pop_back();
    }
    return ready;
  }

  void WaitRead(Time ready) { Wait(ready, false); }
  void Upload(uint64_t bytes) {
    if (bytes == 0) return;
    Time ready;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      ++stats_.upload_requests;
      stats_.upload_bytes += bytes;
      ready = Reserve(bytes, config_.upload_us, &upload_next_);
    }
    Wait(ready, true);
  }
  Stats Snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stats_;
  }

 private:
  struct Key {
    uint64_t file, chunk;
    bool operator==(const Key& rhs) const {
      return file == rhs.file && chunk == rhs.chunk;
    }
  };
  struct Hash {
    size_t operator()(const Key& k) const {
      return std::hash<uint64_t>{}(k.file * 0x9e3779b97f4a7c15ULL + k.chunk);
    }
  };
  struct Entry {
    Time ready;
    std::list<Key>::iterator lru;
  };
  Time Reserve(uint64_t bytes, uint64_t latency, Time* next) {
    Time ready = Clock::now() + std::chrono::microseconds(latency);
    if (config_.bandwidth_mib) {
      const uint64_t rate = config_.bandwidth_mib << 20;
      ready = std::max(ready, *next) +
              std::chrono::microseconds((bytes * 1000000 + rate - 1) / rate);
      *next = ready;
    }
    return ready;
  }
  void Wait(Time ready, bool upload) {
    const Time start = Clock::now();
    if (ready <= start) return;
    std::this_thread::sleep_until(ready);
    const auto elapsed = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                              start)
            .count());
    std::lock_guard<std::mutex> lock(mutex_);
    if (upload) {
      stats_.upload_wait_us += elapsed;
      stats_.max_upload_wait_us = std::max(stats_.max_upload_wait_us, elapsed);
    } else {
      stats_.read_wait_us += elapsed;
      stats_.max_read_wait_us = std::max(stats_.max_read_wait_us, elapsed);
    }
  }
  Config config_;
  mutable std::mutex mutex_;
  Stats stats_;
  Time download_next_{}, upload_next_{};
  std::unordered_map<std::string, uint64_t> files_;
  std::unordered_map<Key, Entry, Hash> cache_;
  std::list<Key> lru_;
};

class RandomFile : public FSRandomAccessFileOwnerWrapper {
 public:
  RandomFile(std::unique_ptr<FSRandomAccessFile>&& file,
             std::shared_ptr<State> state, uint64_t id, uint64_t size)
      : FSRandomAccessFileOwnerWrapper(std::move(file)),
        state_(std::move(state)),
        id_(id),
        size_(size) {}
  IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                Slice* result, char* scratch,
                IODebugContext* dbg) const override {
    state_->WaitRead(state_->ReadReady(id_, size_, offset, n));
    return target()->Read(offset, n, options, result, scratch, dbg);
  }
  IOStatus MultiRead(FSReadRequest* reqs, size_t count,
                     const IOOptions& options, IODebugContext* dbg) override {
    auto ready = State::Clock::now();
    for (size_t i = 0; i < count; ++i) {
      ready = std::max(
          ready, state_->ReadReady(id_, size_, reqs[i].offset, reqs[i].len));
    }
    state_->WaitRead(ready);
    return target()->MultiRead(reqs, count, options, dbg);
  }
  IOStatus Prefetch(uint64_t, size_t, const IOOptions&,
                    IODebugContext*) override {
    // Force normal buffered Read; local OS prefetch must not bypass the model.
    return IOStatus::NotSupported("SST latency model uses buffered reads");
  }
  IOStatus ReadAsync(FSReadRequest&, const IOOptions&,
                     std::function<void(const FSReadRequest&, void*)>, void*,
                     void**, IOHandleDeleter*, IODebugContext*) override {
    return IOStatus::NotSupported("SST latency model is synchronous");
  }

 private:
  std::shared_ptr<State> state_;
  uint64_t id_, size_;
};

class SequentialFile : public FSSequentialFileOwnerWrapper {
 public:
  SequentialFile(std::unique_ptr<FSSequentialFile>&& file,
                 std::shared_ptr<State> state, uint64_t id, uint64_t size)
      : FSSequentialFileOwnerWrapper(std::move(file)),
        state_(std::move(state)),
        id_(id),
        size_(size) {}
  IOStatus Read(size_t n, const IOOptions& options, Slice* result,
                char* scratch, IODebugContext* dbg) override {
    state_->WaitRead(state_->ReadReady(id_, size_, offset_, n));
    auto status = target()->Read(n, options, result, scratch, dbg);
    if (status.ok()) offset_ += result->size();
    return status;
  }
  IOStatus PositionedRead(uint64_t offset, size_t n, const IOOptions& options,
                          Slice* result, char* scratch,
                          IODebugContext* dbg) override {
    state_->WaitRead(state_->ReadReady(id_, size_, offset, n));
    return target()->PositionedRead(offset, n, options, result, scratch, dbg);
  }
  IOStatus Skip(uint64_t n) override {
    auto status = target()->Skip(n);
    if (status.ok()) offset_ += n;
    return status;
  }

 private:
  std::shared_ptr<State> state_;
  uint64_t id_, size_, offset_ = 0;
};

class WritableFile : public FSWritableFileOwnerWrapper {
 public:
  WritableFile(std::unique_ptr<FSWritableFile>&& file,
               std::shared_ptr<State> state)
      : FSWritableFileOwnerWrapper(std::move(file)), state_(std::move(state)) {}
  IOStatus Sync(const IOOptions& options, IODebugContext* dbg) override {
    auto status = target()->Sync(options, dbg);
    if (status.ok()) Upload(options, dbg);
    return status;
  }
  IOStatus Fsync(const IOOptions& options, IODebugContext* dbg) override {
    auto status = target()->Fsync(options, dbg);
    if (status.ok()) Upload(options, dbg);
    return status;
  }
  IOStatus Close(const IOOptions& options, IODebugContext* dbg) override {
    Upload(options, dbg);
    return target()->Close(options, dbg);
  }

 private:
  void Upload(const IOOptions& options, IODebugContext* dbg) {
    const auto size = target()->GetFileSize(options, dbg);
    if (size > uploaded_) state_->Upload(size - uploaded_);
    uploaded_ = size;
  }
  std::shared_ptr<State> state_;
  uint64_t uploaded_ = 0;
};

class FileSystem : public FileSystemWrapper {
 public:
  FileSystem(const std::shared_ptr<ROCKSDB_NAMESPACE::FileSystem>& base,
             std::shared_ptr<State> state)
      : FileSystemWrapper(base), state_(std::move(state)) {}
  const char* Name() const override { return "SSTDelayBenchmarkFileSystem"; }
  static bool IsSst(const std::string& path) {
    return path.size() >= 4 && path.compare(path.size() - 4, 4, ".sst") == 0;
  }
  IOStatus NewRandomAccessFile(const std::string& name,
                               const FileOptions& options,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    auto status = target()->NewRandomAccessFile(name, options, out, dbg);
    if (status.ok() && IsSst(name)) {
      uint64_t size = 0;
      status = target()->GetFileSize(name, IOOptions(), &size, dbg);
      if (status.ok())
        out->reset(new RandomFile(std::move(*out), state_, state_->FileId(name),
                                  size));
    }
    return status;
  }
  IOStatus NewSequentialFile(const std::string& name,
                             const FileOptions& options,
                             std::unique_ptr<FSSequentialFile>* out,
                             IODebugContext* dbg) override {
    auto status = target()->NewSequentialFile(name, options, out, dbg);
    if (status.ok() && IsSst(name)) {
      uint64_t size = 0;
      status = target()->GetFileSize(name, IOOptions(), &size, dbg);
      if (status.ok())
        out->reset(new SequentialFile(std::move(*out), state_,
                                      state_->FileId(name), size));
    }
    return status;
  }
  IOStatus NewWritableFile(const std::string& name, const FileOptions& options,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    auto status = target()->NewWritableFile(name, options, out, dbg);
    if (status.ok() && IsSst(name))
      out->reset(new WritableFile(std::move(*out), state_));
    return status;
  }

 private:
  std::shared_ptr<State> state_;
};

}  // namespace sst_delay
}  // namespace ROCKSDB_NAMESPACE
