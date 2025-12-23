#pragma once

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

template <typename ScopeGuardFuncType>
class ScopeGuard final {
 public:
  explicit ScopeGuard(const ScopeGuardFuncType &f) noexcept
      : func_(f), isDismissed_(false) {}

  explicit ScopeGuard(ScopeGuardFuncType &&f) noexcept
      : func_(f), isDismissed_(false) {}

  ScopeGuard(ScopeGuard &&guard) noexcept
      : func_(std::move(guard.func_)), isDismissed_(guard.isDismissed_) {
    guard.Dismiss();
  }

  ScopeGuard() = delete;
  ScopeGuard(const ScopeGuard &) = delete;
  ScopeGuard &operator=(const ScopeGuard &) = delete;
  ScopeGuard &operator=(ScopeGuard &&) = delete;

  ~ScopeGuard() {
    if (!isDismissed_ && func_) {
      func_();
    }
  }

  void Dismiss() noexcept { isDismissed_ = true; }

 private:
  ScopeGuardFuncType func_;
  bool isDismissed_;
};  // class ScopeGuard

template <typename ScopeGuardFuncType>
ScopeGuard<typename std::decay<ScopeGuardFuncType>::type> MakeScopeGuard(
    ScopeGuardFuncType &&f) {
  return ScopeGuard<typename std::decay<ScopeGuardFuncType>::type>(
      std::forward<ScopeGuardFuncType>(f));
}

}  // namespace ROCKSDB_NAMESPACE