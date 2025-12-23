#pragma once

#include "include/rocksdb/file_system.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class MemSequentialFile : public FSSequentialFile {
 public:
  explicit MemSequentialFile(const char* buf, size_t buf_len,
                             const FileOptions& opts)
      : buf_(buf),
        buf_len_(buf_len),
        use_direct_io_(opts.use_direct_reads),
        use_mmap_read_(opts.use_mmap_reads),
        pos_(0) {}

  ~MemSequentialFile() override {
    buf_ = nullptr;
    buf_len_ = 0;
  }

  IOStatus Read(size_t n, const IOOptions& /*options*/, Slice* result,
                char* scratch, IODebugContext* /*dbg*/) override {
    uint64_t available = buf_len_ - std::min(buf_len_, pos_);
    if (n > available) {
      n = static_cast<size_t>(available);
    }
    if (n == 0) {
      *result = Slice();
      return IOStatus::OK();
    }
    if (scratch) {
      memcpy(scratch, &(buf_[pos_]), n);
      *result = Slice(scratch, n);
    } else {
      *result = Slice(&(buf_[pos_]), n);
    }

    pos_ += result->size();
    return IOStatus::OK();
  }

  bool use_direct_io() const override { return use_direct_io_; }

  IOStatus Skip(uint64_t n) override {
    if (pos_ > buf_len_) {
      return IOStatus::IOError("pos_ > buf_len_");
    }
    const uint64_t available = buf_len_ - pos_;
    if (n > available) {
      n = available;
    }
    pos_ += static_cast<size_t>(n);
    return IOStatus::OK();
  }

 private:
  const char* buf_;
  size_t buf_len_;
  bool use_direct_io_;
  [[maybe_unused]] bool use_mmap_read_;
  size_t pos_;
};

IOStatus NewMemSequentialFile(const char* buf, size_t buf_len,
                              const FileOptions& opts,
                              std::unique_ptr<FSSequentialFile>* result,
                              IODebugContext* /* dbg */) {
  result->reset(new MemSequentialFile(buf, buf_len, opts));
  return IOStatus::OK();
}

}  // namespace ROCKSDB_NAMESPACE