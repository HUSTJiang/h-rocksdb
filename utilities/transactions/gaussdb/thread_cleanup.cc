#include "rocksdb/gaussdb/thread_cleanup.h"

#include "port/port.h"
#include "util/thread_guard.h"

namespace ROCKSDB_NAMESPACE {

void EmptyFunc() {

}

// cleanup func for rocksdb thread
ThreadCleanupFunc kvstore_thread_cleanup_func = EmptyFunc;

void SetThreadCleanupFunc(const ThreadCleanupFunc &func) {
  kvstore_thread_cleanup_func = func;
}

ScopeGuard<ThreadCleanupFunc> MakeThreadCleanupScopeGuard() {
  return MakeScopeGuard(kvstore_thread_cleanup_func);
}

}  // namespace ROCKSDB_NAMESPACE
