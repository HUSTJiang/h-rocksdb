#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <limits>
#include <memory>
#include <utility>

namespace folly {

class ConcurrentBitSet {
 public:
  explicit ConcurrentBitSet(size_t bit_count)
      : bit_count_(bit_count),
        block_count_(BlockCount(bit_count)),
        data_(block_count_ == 0 ? nullptr
                                : new AtomicBlockType[block_count_]) {
    for (size_t i = 0; i < block_count_; ++i) {
      data_[i].store(0, std::memory_order_relaxed);
    }
  }

  ConcurrentBitSet(const ConcurrentBitSet& other)
      : ConcurrentBitSet(other.bit_count_) {
    for (size_t i = 0; i < block_count_; ++i) {
      data_[i].store(other.data_[i].load(std::memory_order_relaxed),
                     std::memory_order_relaxed);
    }
  }

  ConcurrentBitSet& operator=(const ConcurrentBitSet& other) {
    if (this != &other) {
      ConcurrentBitSet copy(other);
      swap(copy);
    }
    return *this;
  }

  ConcurrentBitSet(ConcurrentBitSet&&) noexcept = default;
  ConcurrentBitSet& operator=(ConcurrentBitSet&&) noexcept = default;

  bool set(size_t idx, std::memory_order order = std::memory_order_seq_cst) {
    assert(idx < bit_count_);
    const BlockType mask = kOne << bitOffset(idx);
    return data_[blockIndex(idx)].fetch_or(mask, order) & mask;
  }

  bool reset(size_t idx, std::memory_order order = std::memory_order_seq_cst) {
    assert(idx < bit_count_);
    const BlockType mask = kOne << bitOffset(idx);
    return data_[blockIndex(idx)].fetch_and(~mask, order) & mask;
  }

  bool set(size_t idx, bool value,
           std::memory_order order = std::memory_order_seq_cst) {
    return value ? set(idx, order) : reset(idx, order);
  }

  bool test(size_t idx,
            std::memory_order order = std::memory_order_seq_cst) const {
    assert(idx < bit_count_);
    const BlockType mask = kOne << bitOffset(idx);
    return data_[blockIndex(idx)].load(order) & mask;
  }

  bool operator[](size_t idx) const { return test(idx); }

  size_t size() const { return bit_count_; }

  size_t memory_bytes() const {
    return block_count_ * sizeof(AtomicBlockType);
  }

  void swap(ConcurrentBitSet& other) noexcept {
    using std::swap;
    swap(bit_count_, other.bit_count_);
    swap(block_count_, other.block_count_);
    swap(data_, other.data_);
  }

 private:
#if (ATOMIC_LLONG_LOCK_FREE == 2)
  using BlockType = unsigned long long;
#elif (ATOMIC_LONG_LOCK_FREE == 2)
  using BlockType = unsigned long;
#else
  using BlockType = unsigned int;
#endif
  using AtomicBlockType = std::atomic<BlockType>;

  static constexpr size_t kBitsPerBlock = std::numeric_limits<BlockType>::digits;

  static size_t BlockCount(size_t bit_count) {
    return (bit_count + kBitsPerBlock - 1) / kBitsPerBlock;
  }

  size_t blockIndex(size_t bit) const {
    return bit / kBitsPerBlock;
  }

  static size_t bitOffset(size_t bit) { return bit % kBitsPerBlock; }

  static constexpr BlockType kOne = 1;

  size_t bit_count_ = 0;
  size_t block_count_ = 0;
  std::unique_ptr<AtomicBlockType[]> data_;
};

}  // namespace folly