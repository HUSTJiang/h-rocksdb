// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Built-in route router for the Epoch-Slab layer
// (include/rocksdb/epoch_route_router.h).

#include "rocksdb/epoch_route_router.h"

#include <cstdint>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace {

// The built-in GaussDB route rule is intentionally minimal: the route key of
// every user key is its first 8 bytes, zero padded when the key is shorter.
// There is no metadata decoding, no configuration and no validation, so any
// key layout routes deterministically.
constexpr size_t kRouteKeyBytes = 8;

class GaussdbRouteRouter final : public EpochRouteRouter {
 public:
  const char* Name() const override { return "rocksdb.GaussdbRouteRouter.v1"; }

  void RouteKey(const Slice& user_key, std::string* out) const override {
    const size_t n =
        user_key.size() < kRouteKeyBytes ? user_key.size() : kRouteKeyBytes;
    out->assign(kRouteKeyBytes, '\0');
    if (n != 0) {
      memcpy(&(*out)[0], user_key.data(), n);
    }
  }

  Slice RouteKeyView(const Slice& user_key,
                     std::string* scratch) const override {
    if (user_key.size() >= kRouteKeyBytes)
      return Slice(user_key.data(), kRouteKeyBytes);
    RouteKey(user_key, scratch);
    return Slice(*scratch);
  }

  bool range_ops_are_single_route() const override { return true; }
};

}  // namespace

std::shared_ptr<const EpochRouteRouter> NewGaussdbRouteRouter() {
  return std::make_shared<const GaussdbRouteRouter>();
}

}  // namespace ROCKSDB_NAMESPACE
