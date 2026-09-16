// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Epoch deltas: the immutable, process-internal payload attached to a
// VersionEdit that carries one install transaction's epoch metadata facts.
// A delta is never encoded into the MANIFEST; it is applied by the epoch
// install hook inside VersionSet::ProcessManifestWrites, in the same
// critical section that builds and installs the native Version. This is the
// native-version-management design (docs/epoch_simple_unified_design.md
// section 8): the MANIFEST writer slot is the only serializer, so there is
// no separate writer gate and no second visibility path.

#pragma once

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

enum class EpochDeltaKind : uint8_t {
  kFlush = 0,
  kCompaction = 1,
  kRouteReset = 2,
  kRebuild = 3,
};

// Base payload. The derived structs live next to the engine that produces
// them (db/epoch/epoch_engine.h); VersionEdit only stores the base pointer.
class EpochDelta {
 public:
  virtual ~EpochDelta() = default;
  virtual EpochDeltaKind kind() const = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
