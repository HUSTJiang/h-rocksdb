// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Built-in route routers for the Epoch-Slab layer
// (include/rocksdb/epoch_route_router.h).

#include "rocksdb/epoch_route_router.h"

#include <cstdint>
#include <cstring>

#include "util/coding.h"
#include "util/xxhash.h"

namespace ROCKSDB_NAMESPACE {
namespace {

// Fixed seed for the GaussDB table-hash mode. Changing this constant changes
// every route assignment; the mode and seed are persisted through
// EncodeConfig(), so a reopened database with a different constant is
// rejected by the existing byte-for-byte config validation.
constexpr uint64_t kGaussdbTableHashSeed = 0x9e3779b97f4a7c15ull;
// Trailing extension marker of the kTableHash router config block.
constexpr uint32_t kTableHashConfigMagic = 0x48545247;  // "GRTH"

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
    // The ordered mode keeps the historical 12-byte config byte-identical so
    // databases created before table hashing reopen unchanged. Only the hash
    // mode appends the extension.
    if (options_.mode == GaussdbRouteRouterOptions::Mode::kTableHash) {
      PutFixed32(out, kTableHashConfigMagic);
      PutFixed32(out, static_cast<uint32_t>(options_.mode));
      PutFixed64(out, kGaussdbTableHashSeed);
    }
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
    const size_t n = user_key.size() < end ? user_key.size() : end;
    out->assign(end, '\0');
    if (n != 0) {
      memcpy(&(*out)[0], user_key.data(), n);
    }
  }

  uint64_t AssignRoute(const Slice& user_key,
                       uint64_t route_count) const override {
    if (options_.mode != GaussdbRouteRouterOptions::Mode::kTableHash) {
      return kNoRouteOverride;
    }
    std::string route_key;
    RouteKey(user_key, &route_key);
    const uint64_t h = XXH3_64bits_withSeed(
        route_key.data(), route_key.size(), kGaussdbTableHashSeed);
    return route_count == 0 ? 0 : h % route_count;
  }

  bool overrides_route_assignment() const override {
    return options_.mode == GaussdbRouteRouterOptions::Mode::kTableHash;
  }

  bool range_ops_are_single_route() const override { return true; }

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
