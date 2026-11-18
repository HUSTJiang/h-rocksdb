// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <atomic>
#include <mutex>
#include <thread>

#include "rocksdb/cleanable.h"

namespace ROCKSDB_NAMESPACE {

// Register before capturing a read sequence, and retain through borrowed
// memory's lifetime. Normal readers write only their own slot. Publication
// closes entry briefly, refuses existing readers, and never waits for them.
class DeltaReadLease {
  struct alignas(64) Slot {
    std::atomic<const std::atomic<bool>*> domain{nullptr};
    Slot* next = nullptr;
    Slot* free = nullptr;
  };
  struct Registry {
    std::atomic<Slot*> head{nullptr};
    std::mutex mutex;
    Slot* spare = nullptr;
  };
  static Registry& Domain() {
    static auto* registry = new Registry;
    return *registry;
  }
  struct Cache {
    Slot* free = nullptr;
    size_t size = 0;
    ~Cache() {
      if (!free) return;
      auto& registry = Domain();
      std::lock_guard<std::mutex> lock(registry.mutex);
      while (free) {
        auto* slot = free;
        free = slot->free;
        slot->free = registry.spare;
        registry.spare = slot;
      }
    }
  };
  static Cache& Local() {
    static thread_local Cache cache;
    return cache;
  }
  static void Release(void* pointer, void*) {
    auto* slot = static_cast<Slot*>(pointer);
    slot->domain.store(nullptr, std::memory_order_seq_cst);
    auto& cache = Local();
    if (cache.size < 16) {
      slot->free = cache.free;
      cache.free = slot;
      ++cache.size;
    } else {
      auto& registry = Domain();
      std::lock_guard<std::mutex> lock(registry.mutex);
      slot->free = registry.spare;
      registry.spare = slot;
    }
  }
 public:
  explicit DeltaReadLease(const std::atomic<bool>* gate = nullptr) {
    if (!gate) return;
    auto& local = Local();
    if (local.free) {
      slot_ = local.free;
      local.free = slot_->free;
      --local.size;
    } else {
      auto& domain = Domain();
      std::lock_guard<std::mutex> lock(domain.mutex);
      if (domain.spare) {
        slot_ = domain.spare;
        domain.spare = slot_->free;
      } else {
        slot_ = new Slot;
        slot_->next = domain.head.load(std::memory_order_relaxed);
        domain.head.store(slot_, std::memory_order_seq_cst);
      }
    }
    for (;;) {
      slot_->domain.store(gate, std::memory_order_seq_cst);
      if (!gate->load(std::memory_order_seq_cst)) break;
      slot_->domain.store(nullptr, std::memory_order_seq_cst);
      std::this_thread::yield();
    }
  }
  ~DeltaReadLease() { if (slot_) Release(slot_, nullptr); }
  DeltaReadLease(const DeltaReadLease&) = delete;
  DeltaReadLease& operator=(const DeltaReadLease&) = delete;
  void TransferTo(Cleanable* target) {
    if (!slot_) return;
    target->RegisterCleanup(Release, slot_, nullptr);
    slot_ = nullptr;
  }
  static bool TryClose(std::atomic<bool>* gate) {
    bool open = false;
    if (!gate->compare_exchange_strong(open, true, std::memory_order_seq_cst))
      return false;
    for (auto* slot = Domain().head.load(std::memory_order_seq_cst); slot;
         slot = slot->next) {
      if (slot->domain.load(std::memory_order_seq_cst) == gate) {
        gate->store(false, std::memory_order_seq_cst);
        return false;
      }
    }
    return true;
  }
 private:
  Slot* slot_ = nullptr;
};

}  // namespace ROCKSDB_NAMESPACE
