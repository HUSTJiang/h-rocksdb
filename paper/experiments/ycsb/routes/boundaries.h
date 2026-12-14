#pragma once
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include "rocksdb/comparator.h"
#include "rocksdb/epoch_route_router.h"
#include "util/coding.h"

namespace rk = ROCKSDB_NAMESPACE;

// The test extension uses the existing persisted router identity and
// length-prefixed byte strings. This router never changes the stored key.
class OrderedBoundaries final : public rk::EpochRouteRouter {
 public:
  explicit OrderedBoundaries(std::vector<std::string> keys) : keys_(std::move(keys)) {}
  const char* Name() const override { return "OrderedBoundaries.v1"; }
  void EncodeConfig(std::string* out) const override {
    out->clear();
    for (const auto& s : keys_) rk::PutLengthPrefixedSlice(out, s);
  }
  void RouteKey(const rk::Slice& key, std::string* out) const override {
    out->assign(key.data(), key.size());
  }
  rk::Slice RouteKeyView(const rk::Slice& key, std::string*) const override {
    return key;
  }
  rk::Status ValidateComparator(const rk::Comparator& cmp) const override {
    if (&cmp != rk::BytewiseComparator())
      return rk::Status::InvalidArgument("bytewise comparator required");
    return rk::Status::OK();
  }
 private:
  const std::vector<std::string> keys_;
};

// 16 equal-width intervals over the unsigned 64-bit ID domain. There is
// no inspection of the loaded rows, frequencies or request seeds.
inline std::string native_key(uint64_t n) {
  auto text = std::to_string(n);
  return std::string("user") + std::string(28 - text.size(), '0') + text;
}
inline std::vector<std::string> id_splits() {
  std::vector<std::string> keys;
  for (uint64_t i = 1; i < 16; ++i) keys.push_back(native_key(i << 60));
  return keys;
}
