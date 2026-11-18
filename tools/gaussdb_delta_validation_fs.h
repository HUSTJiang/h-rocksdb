#pragma once
#include <array>
#include <atomic>
#include <mutex>
#include <unordered_map>

#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/listener.h"

namespace ROCKSDB_NAMESPACE {
namespace read_chain_bench {
// Counts successful native FileSystem append bytes, including MANIFEST/GDCT
// metadata. It never changes I/O policy, adds waits, or counts preallocation.
class ValidationCountFS : public FileSystemWrapper, public EventListener {
 public:
  ValidationCountFS() : FileSystemWrapper(FileSystem::Default()) {}
  const char* Name() const override { return "ValidationCountFS"; }
  std::atomic<uint64_t> all{0}, sst{0}, wal{0}, other{0};
  // Resolve CF attribution once at file creation, then accumulate per handle.
  struct Binding {
    unsigned cf;
    unsigned reason;
  };
  std::mutex bindings_mutex;
  std::unordered_map<std::string, Binding> bindings;
  std::array<std::array<std::atomic<uint64_t>, 2>, 5> cf_bytes{};
  // Optional phase accounting for prepared-fixture benchmarks. A file can
  // span the preparation/measurement boundary; tag its actual Append calls.
  std::atomic<bool> measuring{false};
  std::atomic<uint64_t> measured_wal{0}, measured_other{0};
  std::array<std::array<std::atomic<uint64_t>, 2>, 5> measured_cf_bytes{};
  std::atomic<uint64_t> failed_write_requests{0};
  void OnTableFileCreationStarted(
      const TableFileCreationBriefInfo& info) override {
    unsigned cf = info.cf_name == "delta"     ? 0
                  : info.cf_name == "index"   ? 1
                  : info.cf_name == "cudesc"  ? 2
                  : info.cf_name == "default" ? 3
                                              : 4;
    std::lock_guard<std::mutex> lock(bindings_mutex);
    bindings[info.file_path] = {
        cf, info.reason == TableFileCreationReason::kCompaction ? 1U : 0U};
  }
  class Writer : public FSWritableFileOwnerWrapper {
   public:
    Writer(std::unique_ptr<FSWritableFile> file, ValidationCountFS* owner,
           std::atomic<uint64_t>* category, Binding binding)
        : FSWritableFileOwnerWrapper(std::move(file)),
          binding_(binding),
          owner_(owner),
          category_(category) {}
    ~Writer() override { Commit(); }
    IOStatus Close(const IOOptions& io, IODebugContext* dbg) override {
      auto status = target()->Close(io, dbg);
      Commit();
      return status;
    }
    IOStatus Append(const Slice& data, const IOOptions& io,
                    IODebugContext* dbg) override {
      auto status = target()->Append(data, io, dbg);
      Count(status, data.size());
      return status;
    }
    IOStatus Append(const Slice& data, const IOOptions& io,
                    const DataVerificationInfo& verification,
                    IODebugContext* dbg) override {
      auto status = target()->Append(data, io, verification, dbg);
      Count(status, data.size());
      return status;
    }
    IOStatus PositionedAppend(const Slice& data, uint64_t offset,
                              const IOOptions& io,
                              IODebugContext* dbg) override {
      auto status = target()->PositionedAppend(data, offset, io, dbg);
      Count(status, data.size());
      return status;
    }
    IOStatus PositionedAppend(const Slice& data, uint64_t offset,
                              const IOOptions& io,
                              const DataVerificationInfo& verification,
                              IODebugContext* dbg) override {
      auto status =
          target()->PositionedAppend(data, offset, io, verification, dbg);
      Count(status, data.size());
      return status;
    }

   private:
    void Commit() {
      if (committed_) return;
      committed_ = true;
      if (category_ == &owner_->sst)
        owner_->cf_bytes[binding_.cf][binding_.reason].fetch_add(
            local_bytes_, std::memory_order_relaxed);
      if (category_ == &owner_->sst)
        owner_->measured_cf_bytes[binding_.cf][binding_.reason].fetch_add(
            measured_bytes_, std::memory_order_relaxed);
    }
    void Count(const IOStatus& status, size_t bytes) {
      if (status.ok()) {
        owner_->all.fetch_add(bytes, std::memory_order_relaxed);
        category_->fetch_add(bytes, std::memory_order_relaxed);
        local_bytes_ += bytes;
        if (owner_->measuring.load(std::memory_order_relaxed)) {
          measured_bytes_ += bytes;
          if (category_ == &owner_->wal)
            owner_->measured_wal.fetch_add(bytes, std::memory_order_relaxed);
          else if (category_ == &owner_->other)
            owner_->measured_other.fetch_add(bytes, std::memory_order_relaxed);
        }
      } else {
        owner_->failed_write_requests.fetch_add(bytes,
                                                std::memory_order_relaxed);
      }
    }
    Binding binding_;
    uint64_t local_bytes_ = 0;
    uint64_t measured_bytes_ = 0;
    bool committed_ = false;
    ValidationCountFS* owner_;
    std::atomic<uint64_t>* category_;
  };
  void Wrap(const std::string& name, std::unique_ptr<FSWritableFile>* out) {
    auto suffix = name.size() >= 4 ? name.substr(name.size() - 4) : "";
    auto* counter = suffix == ".sst" ? &sst : suffix == ".log" ? &wal : &other;
    Binding binding{4, 0};
    if (counter == &sst) {
      std::lock_guard<std::mutex> lock(bindings_mutex);
      auto found = bindings.find(name);
      if (found != bindings.end()) {
        binding = found->second;
        bindings.erase(found);
      }
    }
    out->reset(new Writer(std::move(*out), this, counter, binding));
  }
  IOStatus NewWritableFile(const std::string& name, const FileOptions& options,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    auto status = target()->NewWritableFile(name, options, out, dbg);
    if (status.ok()) Wrap(name, out);
    return status;
  }
  IOStatus ReopenWritableFile(const std::string& name,
                              const FileOptions& options,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    auto status = target()->ReopenWritableFile(name, options, out, dbg);
    if (status.ok()) Wrap(name, out);
    return status;
  }
  IOStatus ReuseWritableFile(const std::string& name,
                             const std::string& old_name,
                             const FileOptions& options,
                             std::unique_ptr<FSWritableFile>* out,
                             IODebugContext* dbg) override {
    auto status =
        target()->ReuseWritableFile(name, old_name, options, out, dbg);
    if (status.ok()) Wrap(name, out);
    return status;
  }
};
}  // namespace read_chain_bench
}  // namespace ROCKSDB_NAMESPACE
