#pragma once

#include <functional>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

using ThreadCleanupFunc = std::function<void()>;

void SetThreadCleanupFunc(const ThreadCleanupFunc &func);

} // namespace ROCKSDB_NAMESPACE