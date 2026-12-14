// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/partition_map.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <limits>
#include <utility>

#include "db/epoch/epoch_algebra.h"
#include "rocksdb/comparator.h"
#include "rocksdb/epoch_ordered_boundaries.h"
#include "util/coding.h"
#include "util/xxhash.h"

namespace ROCKSDB_NAMESPACE {
namespace {

constexpr char kOrderedBoundaryName[] = "OrderedBoundaries.v1";

// The manifest extension contains the same length-prefixed keys as the
// physical split list. Point routing, stage clipping and recovery must use
// exactly that order, including embedded zeros and keys of differing lengths.
class OrderedBoundaryRouter final : public EpochRouteRouter {
 public:
  explicit OrderedBoundaryRouter(std::string bytes)
      : config_(std::move(bytes)) {}
  const char* Name() const override { return kOrderedBoundaryName; }
  void EncodeConfig(std::string* dst) const override { *dst = config_; }
  void RouteKey(const Slice& key, std::string* dst) const override {
    dst->assign(key.data(), key.size());
  }
  Slice RouteKeyView(const Slice& key, std::string*) const override {
    return key;
  }
  Status ValidateComparator(const Comparator& cmp) const override {
    if (&cmp != BytewiseComparator()) {
      return Status::InvalidArgument(
          "epoch slab: ordered boundaries require BytewiseComparator");
    }
    return Status::OK();
  }

 private:
  const std::string config_;
};

Status EncodeBoundaries(const std::vector<std::string>& keys,
                        std::string* encoded) {
  encoded->clear();
  for (size_t i = 0; i < keys.size(); ++i) {
    const Slice key(keys[i]);
    if (key.empty() || (i > 0 && key.compare(keys[i - 1]) <= 0)) {
      return Status::InvalidArgument(
          "epoch slab: expected strictly increasing, nonempty split keys");
    }
    if (key.size() > std::numeric_limits<uint32_t>::max() ||
        encoded->size() + VarintLength(key.size()) + key.size() >
            std::numeric_limits<uint32_t>::max()) {
      return Status::InvalidArgument("epoch slab: ordered boundaries too large");
    }
    PutLengthPrefixedSlice(encoded, key);
  }
  return Status::OK();
}

}  // namespace

Status NewOrderedBoundaryRouter(
    const std::vector<std::string>& boundaries,
    std::shared_ptr<const EpochRouteRouter>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("epoch slab: missing route router output");
  }
  std::string encoded;
  Status s = EncodeBoundaries(boundaries, &encoded);
  if (!s.ok()) return s;
  *result = std::make_shared<const OrderedBoundaryRouter>(std::move(encoded));
  return Status::OK();
}

namespace epoch {

namespace {
// Big-endian fixed-width encoding keeps byte order identical to numeric
// order so boundary strings compare correctly with bytewise comparators.
std::string EncodeBeBytes(uint64_t value, uint32_t nbytes) {
  std::string out(nbytes, '\0');
  for (uint32_t i = 0; i < nbytes; i++) {
    out[nbytes - 1 - i] = static_cast<char>((value >> (8 * i)) & 0xFF);
  }
  return out;
}

Slice PrefixOf(const Slice& key, uint32_t n) {
  return n == 0 ? key : Slice(key.data(), std::min<size_t>(key.size(), n));
}

// Trailing extension marker of the optional route-router identity block.
constexpr uint32_t kRouteRouterExtensionMagic = 0x52525045;  // "EPRR"

// Immediate bytewise successor of `begin`: the smallest byte string strictly
// greater than every key that starts with `begin`. It increments the last byte
// that is not 0xFF and drops the cleared 0xFF tail. Both the truncated form
// and the same-length zero-padded form are accepted: DWS produces the
// whole-relation upper bound with KVPack's `Successor` (see
// IndexMetaBinpacker::PackRange(RelFileNode) -> IndexBinpacking::operator++),
// whose carry representation is not observable here for keys that fit the
// packed metadata prefix.
bool IsImmediateSuccessor(const Slice& begin, const Slice& end) {
  if (begin.empty() || end.empty()) {
    return false;
  }
  size_t keep = begin.size();
  while (keep > 0 &&
         static_cast<unsigned char>(begin[keep - 1]) == 0xFF) {
    --keep;
  }
  if (keep == 0) {
    return false;  // all 0xFF: no bytewise successor exists
  }
  std::string truncated(begin.data(), keep);
  truncated[keep - 1] = static_cast<char>(
      static_cast<unsigned char>(truncated[keep - 1]) + 1);
  if (end == Slice(truncated)) {
    return true;
  }
  std::string padded = truncated;
  padded.append(begin.size() - keep, '\0');
  return end == Slice(padded);
}
}  // namespace

Slice PartitionMap::ExtractPrefix(const Slice& user_key) const {
  if (route_router_ != nullptr) {
    // One scratch buffer per thread: ExtractPrefix runs on the read hot path
    // from many threads, and the returned slice is consumed before the next
    // call on the same thread.
    static thread_local std::string route_key;
    return route_router_->RouteKeyView(user_key, &route_key);
  }
  return PrefixOf(user_key, ordered_prefix_bytes_);
}

uint64_t PartitionMap::Hash64(const Slice& cfid_user_key, uint64_t seed) {
  // XXH3-64 via the low half of XXH3-128 with the path seed (docs 5.1).
  XXH128_hash_t h = XXH3_128bits_withSeed(cfid_user_key.data(),
                                          cfid_user_key.size(), seed);
  return h.low64;
}

Status PartitionMap::Create(const EpochSlabOptions& options, PartitionMap* out) {
  Status s = ValidateFanoutConfig(options.fanout, options.non_bottom_stages);
  if (!s.ok()) return s;
  out->fanout_ = options.fanout;
  out->non_bottom_stages_ = options.non_bottom_stages;
  out->mode_ = options.path_assignment_mode;
  out->ordered_prefix_bytes_ = options.ordered_prefix_bytes;
  out->path_hash_seed_ = options.path_hash_seed;
  out->version_ = 1;
  out->route_router_ = options.route_router;
  if (out->route_router_ == nullptr) {
    out->route_router_ = NewGaussdbRouteRouter();
  }
  if (out->route_router_ != nullptr) {
    out->route_router_name_ = out->route_router_->Name();
    out->route_router_->EncodeConfig(&out->route_router_config_);
  } else {
    out->route_router_name_.clear();
    out->route_router_config_.clear();
  }
  // A router that takes over route assignment (GaussDB table hash) has no
  // key-range semantics to preserve, so it requires the hash execution mode
  // (single-pass compaction fallback, docs/epoch_gaussdb_single_table_read_design.md
  // sections 4.2/4.3). Ordered range-based planning would misinterpret the
  // route ids.
  if (out->route_router_ != nullptr &&
      out->route_router_->overrides_route_assignment() &&
      out->mode_ != PathAssignmentMode::kHash) {
    return Status::InvalidArgument(
        "epoch slab: route-assignment-overriding router requires "
        "PathAssignmentMode::kHash");
  }
  uint64_t fh = 0;
  // H includes stage0, which is the single shared root.
  s = CheckedPow(options.fanout, options.non_bottom_stages - 1, &fh);
  if (!s.ok()) return s;
  out->fanout_pow_h_ = fh;

  // Derive uniform bottom splits: smallest n with 256^n >= f^H.  Split
  // points are in the same numeric prefix domain used by AssignBottom(),
  // rather than the route ordinal domain.  This keeps route assignment and
  // range membership identical while distributing the complete prefix space.
  uint32_t nbytes = 1;
  while ((static_cast<uint64_t>(1) << (8 * nbytes)) < fh) {
    nbytes++;
    if (nbytes >= 8) {
      return Status::InvalidArgument("epoch slab: f^H too large for prefixes");
    }
  }
  if (out->route_router_ == nullptr &&
      out->mode_ == PathAssignmentMode::kOrderedPrefix &&
      out->ordered_prefix_bytes_ != 0 &&
      out->ordered_prefix_bytes_ < nbytes) {
    return Status::InvalidArgument(
        "epoch slab: ordered_prefix_bytes too small to split f^H ranges");
  }
  out->bottom_splits_.clear();
  if (out->route_router_name_ == kOrderedBoundaryName) {
    if (out->mode_ != PathAssignmentMode::kOrderedPrefix ||
        out->ordered_prefix_bytes_ != 0 ||
        out->route_router_->overrides_route_assignment() ||
        out->route_router_->range_ops_are_single_route()) {
      return Status::InvalidArgument(
          "epoch slab: ordered boundaries require full ordered keys");
    }
    Slice bytes(out->route_router_config_);
    for (uint64_t j = 1; j < fh; ++j) {
      Slice split;
      if (!GetLengthPrefixedSlice(&bytes, &split)) {
        return Status::InvalidArgument("epoch slab: missing ordered boundary");
      }
      out->bottom_splits_.emplace_back(split.data(), split.size());
    }
    // Rebind the reserved identity to the built-in full-key implementation.
    // A custom implementation cannot silently supply a different RouteKey.
    s = NewOrderedBoundaryRouter(out->bottom_splits_, &out->route_router_);
    if (!s.ok()) return s;
    std::string canonical;
    out->route_router_->EncodeConfig(&canonical);
    if (!bytes.empty() || canonical != out->route_router_config_) {
      return Status::InvalidArgument("epoch slab: malformed ordered boundaries");
    }
    out->uniform_split_bytes_ = 0;
  } else {
    out->uniform_split_bytes_ = nbytes;
    out->bottom_splits_.reserve(fh - 1);
    const uint64_t prefix_domain = uint64_t{1} << (8 * nbytes);
    for (uint64_t j = 1; j < fh; ++j) {
      const uint64_t split = static_cast<uint64_t>(
          (static_cast<unsigned __int128>(j) * prefix_domain) / fh);
      out->bottom_splits_.push_back(EncodeBeBytes(split, nbytes));
    }
  }

  // Materialize bottom ranges: range 0 = [-inf, S_1), middle ranges, last
  // range = [S_{f^H-1}, +inf).
  out->bottom_ranges_.clear();
  out->bottom_ranges_.reserve(fh);
  for (uint64_t r = 0; r < fh; r++) {
    KeyRange kr;
    if (r > 0) {
      kr.has_smallest = true;
      kr.smallest = out->bottom_splits_[r - 1];
    }
    if (r + 1 < fh) {
      kr.has_largest = true;
      kr.largest_exclusive = out->bottom_splits_[r];
    }
    out->bottom_ranges_.push_back(kr);
  }

  if (out->mode_ == PathAssignmentMode::kOrderedPrefix) {
    // Stage s has f^s contiguous ranges; stage0 is the shared root.
    out->stage_ranges_.assign(out->non_bottom_stages_, {});
    for (uint32_t st = 0; st < out->non_bottom_stages_; st++) {
      uint64_t count = 1;
      for (uint32_t i = 0; i < st; i++) count *= out->fanout_;
      const uint64_t g = fh / count;  // bottom ranges per stage partition
      assert(g * count == fh);
      out->stage_ranges_[st].reserve(count);
      for (uint64_t p = 0; p < count; p++) {
        KeyRange kr;
        if (p > 0) {
          kr.has_smallest = true;
          kr.smallest = out->bottom_splits_[p * g - 1];
        }
        if (p + 1 < count) {
          kr.has_largest = true;
          kr.largest_exclusive = out->bottom_splits_[(p + 1) * g - 1];
        }
        out->stage_ranges_[st].push_back(kr);
      }
    }
  }
  return Status::OK();
}

uint64_t PartitionMap::AssignBottom(const Slice& user_key) const {
  // Routers that own route assignment (GaussDB table hash) bypass the
  // ordered route-key mapping entirely; the id domain is the router's.
  if (route_router_ != nullptr &&
      route_router_->overrides_route_assignment()) {
    const uint64_t route =
        route_router_->AssignRoute(user_key, fanout_pow_h_);
    if (route != EpochRouteRouter::kNoRouteOverride) {
      return route < fanout_pow_h_ ? route : fanout_pow_h_ - 1;
    }
  }
  const Slice p = ExtractPrefix(user_key);
  if (mode_ == PathAssignmentMode::kOrderedPrefix &&
      uniform_split_bytes_ != 0 && p.size() >= uniform_split_bytes_ &&
      uniform_split_bytes_ <= 8) {
    uint64_t value = 0;
    for (uint32_t i = 0; i < uniform_split_bytes_; ++i) {
      value = (value << 8) | static_cast<unsigned char>(p[i]);
    }
    // Map the complete prefix domain uniformly onto f^H ranges.  Clamping
    // every value above f^H to the final route would overload that route (for
    // example, 8-bit prefixes with 64 routes put 75% of keys in one bucket).
    // domain is 2^(8*uniform_split_bytes_); the division is an exact shift.
    return static_cast<uint64_t>((static_cast<unsigned __int128>(value) *
                                  fanout_pow_h_) >>
                                 (8 * uniform_split_bytes_));
  }
  // idx = number of splits <= prefix.
  auto it = std::upper_bound(
      bottom_splits_.begin(), bottom_splits_.end(), p,
      [](const Slice& a, const std::string& b) { return a.compare(b) < 0; });
  return static_cast<uint64_t>(it - bottom_splits_.begin());
}

bool PartitionMap::SingleRouteRange(const Slice& begin, const Slice& end,
                                    uint64_t* route) const {
  if (route_router_ == nullptr ||
      !route_router_->range_ops_are_single_route()) {
    return false;
  }
  // RouteKeyFor() returns thread-local scratch; copy before the second call.
  const std::string begin_route = RouteKeyFor(begin).ToString();
  const std::string end_route = RouteKeyFor(end).ToString();
  if (begin_route == end_route) {
    *route = AssignBottom(begin);
    return true;
  }
  // Whole-relation packed range [P, P+1): DWS packs the relation's metadata
  // prefix as the lower bound and its immediate bytewise successor as the
  // exclusive upper bound (KVPack / IndexMetaBinpacker::PackRange; the
  // 2026-09-23 truncate incident used start=...05DB end=...05DC, both 8
  // bytes). `begin == begin_route` proves the lower bound is exactly the
  // router's route key, so every key of [P, P+1) starts with P (shorter keys
  // sort below it), carries the same route key and therefore routes to
  // AssignBottom(P): one route, no cross-route fallback. The whole-database
  // PackRange(Oid) advances only the db field (P(db,0) -> P(db+1,0)), which
  // is not the immediate successor of the 8-byte prefix, so it keeps the
  // conservative multi-route handling.
  if (begin.size() == begin_route.size() && begin == Slice(begin_route) &&
      IsImmediateSuccessor(begin, end)) {
    *route = AssignBottom(begin);
    return true;
  }
  return false;
}

uint64_t PartitionMap::StagePartitionCount(uint32_t stage) const {
  assert(stage < non_bottom_stages_);
  // Stage `stage` holds f^stage partitions. Stage0 is the single shared root;
  // the last non-bottom stage has one partition per bottom-route group.
  // EpochSnapshot::PartitionCount must stay identical.
  uint64_t count = 1;
  for (uint32_t i = 0; i < stage; i++) count *= fanout_;
  return count;
}

uint64_t PartitionMap::PathForRoute(uint64_t route_id, uint32_t stage) const {
  assert(stage < non_bottom_stages_);
  // Same mapping as EpochSnapshot::PathPartition: partition at `stage` is
  // the route's ancestor `stage` levels up the f-ary tree.
  uint64_t divisor = 1;
  for (uint32_t i = stage + 1; i < non_bottom_stages_; i++) divisor *= fanout_;
  return route_id / divisor;
}

void PartitionMap::Encode(std::string* out) const {
  PutFixed32(out, fanout_);
  PutFixed32(out, non_bottom_stages_);
  PutVarint32(out, static_cast<uint32_t>(mode_));
  PutFixed32(out, ordered_prefix_bytes_);
  PutFixed64(out, path_hash_seed_);
  PutFixed64(out, version_);
  PutVarint32(out, static_cast<uint32_t>(bottom_splits_.size()));
  for (const auto& sp : bottom_splits_) {
    PutLengthPrefixedSlice(out, Slice(sp));
  }
  // Optional trailing extension: absent for the default prefix router, so
  // databases created before the feature keep byte-identical configs.
  if (!route_router_name_.empty()) {
    PutFixed32(out, kRouteRouterExtensionMagic);
    PutLengthPrefixedSlice(out, Slice(route_router_name_));
    PutLengthPrefixedSlice(out, Slice(route_router_config_));
  }
}

Status PartitionMap::Decode(const Slice& in, PartitionMap* out) {
  Slice s = in;
  uint32_t fanout = 0, stages = 0, prefix_bytes = 0;
  uint8_t mode = 0;
  uint64_t seed = 0, version = 0;
  uint32_t mode_v = 0;
  if (!GetFixed32(&s, &fanout) || !GetFixed32(&s, &stages) ||
      !GetVarint32(&s, &mode_v) || !GetFixed32(&s, &prefix_bytes) ||
      !GetFixed64(&s, &seed) || !GetFixed64(&s, &version)) {
    return Status::Corruption("epoch slab: partition map decode failed");
  }
  mode = static_cast<uint8_t>(mode_v);
  uint32_t n = 0;
  if (!GetVarint32(&s, &n) || n > s.size() ||
      !ValidateFanoutConfig(fanout, stages).ok() ||
      (mode_v != static_cast<uint32_t>(PathAssignmentMode::kOrderedPrefix) &&
       mode_v != static_cast<uint32_t>(PathAssignmentMode::kHash))) {
    return Status::Corruption("epoch slab: partition map decode failed");
  }
  out->fanout_ = fanout;
  out->non_bottom_stages_ = stages;
  out->mode_ = static_cast<PathAssignmentMode>(mode);
  out->ordered_prefix_bytes_ = prefix_bytes;
  out->path_hash_seed_ = seed;
  out->version_ = version;
  out->bottom_splits_.clear();
  out->uniform_split_bytes_ = 0;
  out->bottom_splits_.reserve(n);
  for (uint32_t i = 0; i < n; i++) {
    Slice sp;
    if (!GetLengthPrefixedSlice(&s, &sp)) {
      return Status::Corruption("epoch slab: partition map decode failed");
    }
    out->bottom_splits_.emplace_back(sp.data(), sp.size());
  }
  // Optional route-router identity extension. `Decode` recovers the
  // persisted identity only; routing requires re-binding the router through
  // Create() (production recovery rebuilds the map from options and
  // validates it byte-for-byte against the persisted config).
  out->route_router_.reset();
  out->route_router_name_.clear();
  out->route_router_config_.clear();
  if (!s.empty()) {
    uint32_t magic = 0;
    Slice name;
    Slice config;
    if (!GetFixed32(&s, &magic) || magic != kRouteRouterExtensionMagic ||
        !GetLengthPrefixedSlice(&s, &name) ||
        !GetLengthPrefixedSlice(&s, &config) || !s.empty()) {
      return Status::Corruption(
          "epoch slab: partition map route router extension is malformed");
    }
    out->route_router_name_.assign(name.data(), name.size());
    out->route_router_config_.assign(config.data(), config.size());
  }
  if (out->route_router_name_ == kOrderedBoundaryName) {
    std::string canonical;
    if (out->mode_ != PathAssignmentMode::kOrderedPrefix ||
        out->ordered_prefix_bytes_ != 0 ||
        !EncodeBoundaries(out->bottom_splits_, &canonical).ok() ||
        canonical != out->route_router_config_) {
      return Status::Corruption(
          "epoch slab: ordered router does not match persisted split keys");
    }
  }
  // A decoded split list is authoritative. Even [0x01, 0x02, 0x03] can be
  // intentional. Arithmetic assignment is only enabled by Create() when it
  // constructs the uniform layout itself.
  Status st = CheckedPow(fanout, stages - 1, &out->fanout_pow_h_);
  if (!st.ok()) return st;
  if (out->bottom_splits_.size() + 1 != out->fanout_pow_h_) {
    return Status::Corruption(
        "epoch slab: partition map split count != f^(H-1) - 1");
  }
  out->bottom_ranges_.clear();
  out->bottom_ranges_.reserve(out->fanout_pow_h_);
  for (uint64_t r = 0; r < out->fanout_pow_h_; r++) {
    KeyRange kr;
    if (r > 0) {
      kr.has_smallest = true;
      kr.smallest = out->bottom_splits_[r - 1];
    }
    if (r + 1 < out->fanout_pow_h_) {
      kr.has_largest = true;
      kr.largest_exclusive = out->bottom_splits_[r];
    }
    out->bottom_ranges_.push_back(kr);
  }
  if (out->mode_ == PathAssignmentMode::kOrderedPrefix) {
    out->stage_ranges_.assign(out->non_bottom_stages_, {});
    for (uint32_t stg = 0; stg < out->non_bottom_stages_; stg++) {
      uint64_t count = 1;
      for (uint32_t i = 0; i < stg; i++) count *= out->fanout_;
      const uint64_t g = out->fanout_pow_h_ / count;
      out->stage_ranges_[stg].reserve(count);
      for (uint64_t p = 0; p < count; p++) {
        KeyRange kr;
        if (p > 0) {
          kr.has_smallest = true;
          kr.smallest = out->bottom_splits_[p * g - 1];
        }
        if (p + 1 < count) {
          kr.has_largest = true;
          kr.largest_exclusive = out->bottom_splits_[(p + 1) * g - 1];
        }
        out->stage_ranges_[stg].push_back(kr);
      }
    }
  }
  return Status::OK();
}

Status PathAllocator::ValidateComparator(const Comparator& comparator) const {
  // Prefix boundary monotonicity requires a comparator without user
  // timestamps (docs section 5.2).
  if (comparator.timestamp_size() != 0) {
    return Status::InvalidArgument(
        "epoch slab: user-defined timestamps are not supported");
  }
  // Custom comparators are supported (docs 7.5.9): the only hard requirement
  // is the timestamp check above. The caller is responsible for ordering
  // user keys consistently with the route-key order (a custom router may
  // enforce additional constraints through this hook).
  if (map_->route_router() != nullptr) {
    return map_->route_router()->ValidateComparator(comparator);
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
