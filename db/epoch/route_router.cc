// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Built-in route routers for the Epoch-Slab layer
// (include/rocksdb/epoch_route_router.h).

#include "rocksdb/epoch_route_router.h"

#include <cstdint>

#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {

class GaussdbRouteRouter final : public EpochRouteRouter {
 public:
  explicit GaussdbRouteRouter(const GaussdbRouteRouterOptions& options)
      : options_(options) {}

  const char* Name() const override { return "rocksdb.GaussdbRouteRouter.v1"; }

  void EncodeConfig(std::string* out) const override {
    out->clear();
    PutFixed32(out, options_.db_id_offset);
    PutFixed32(out, options_.table_id_offset);
    PutFixed32(out, options_.id_bytes);
  }

  void RouteKey(const Slice& user_key, std::string* out) const override {
    // The route key is the leading metadata prefix through the end of the
    // table-id field, so it stays a byte prefix of the user key (the router
    // contract) for any configured offsets. Bytes past the end of a
    // short/malformed key read as zero, which keeps the mapping
    // deterministic instead of aborting the read path.
    const uint32_t db_end =
        options_.db_id_offset + options_.id_bytes;
    const uint32_t table_end =
        options_.table_id_offset + options_.id_bytes;
    const uint32_t end = db_end > table_end ? db_end : table_end;
    out->clear();
    out->reserve(end);
    for (uint32_t i = 0; i < end; i++) {
      out->push_back(i < user_key.size() ? user_key[i] : '\0');
    }
  }

 private:
  GaussdbRouteRouterOptions options_;
};

}  // namespace

std::shared_ptr<const EpochRouteRouter> NewGaussdbRouteRouter(
    const GaussdbRouteRouterOptions& options) {
  if (options.id_bytes == 0 || options.id_bytes > 8) {
    return nullptr;
  }
  return std::make_shared<const GaussdbRouteRouter>(options);
}

}  // namespace ROCKSDB_NAMESPACE
