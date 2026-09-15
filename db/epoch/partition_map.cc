// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/partition_map.h"

#include <algorithm>
#include <cstdio>
#include <cstring>

#include "db/epoch/epoch_algebra.h"
#include "rocksdb/comparator.h"
#include "util/coding.h"
#include "util/xxhash.h"

namespace ROCKSDB_NAMESPACE {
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
}  // namespace

Slice PartitionMap::ExtractPrefix(const Slice& user_key) const {
  if (route_router_ != nullptr) {
    // One scratch buffer per thread: ExtractPrefix runs on the read hot path
    // from many threads, and the returned slice is consumed before the next
    // call on the same thread.
    static thread_local std::string route_key;
    route_router_->RouteKey(user_key, &route_key);
    return Slice(route_key);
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
  if (out->route_router_ == nullptr && options.enable_gaussdb_route_router) {
    out->route_router_ = NewGaussdbRouteRouter();
    if (out->route_router_ == nullptr) {
      return Status::InvalidArgument(
          "epoch slab: invalid GaussDB route router options");
    }
  }
  if (out->route_router_ != nullptr) {
    out->route_router_name_ = out->route_router_->Name();
    out->route_router_->EncodeConfig(&out->route_router_config_);
  } else {
    out->route_router_name_.clear();
    out->route_router_config_.clear();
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
    if (nbytes > 8) {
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
  out->uniform_split_bytes_ = nbytes;
  out->bottom_splits_.reserve(fh - 1);
  const uint64_t prefix_domain = uint64_t{1} << (8 * nbytes);
  for (uint64_t j = 1; j < fh; j++) {
    const uint64_t split = static_cast<uint64_t>(
        (static_cast<unsigned __int128>(j) * prefix_domain) / fh);
    out->bottom_splits_.push_back(EncodeBeBytes(split, nbytes));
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
    const uint64_t domain = uint64_t{1} << (8 * uniform_split_bytes_);
    return static_cast<uint64_t>((static_cast<unsigned __int128>(value) *
                                  fanout_pow_h_) /
                                 domain);
  }
  // idx = number of splits <= prefix.
  auto it = std::upper_bound(
      bottom_splits_.begin(), bottom_splits_.end(), p,
      [](const Slice& a, const std::string& b) { return a.compare(b) < 0; });
  return static_cast<uint64_t>(it - bottom_splits_.begin());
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

uint64_t PartitionMap::AssignForStage(const Slice& user_key,
                                      uint32_t stage) const {
  assert(stage < non_bottom_stages_);
  if (stage == 0) return 0;  // single root (docs section 5)
  if (stage + 1 == non_bottom_stages_) return AssignBottom(user_key);
  if (mode_ == PathAssignmentMode::kHash) {
    std::string buf;
    // Hash input: CFID || route key. Without a router the route key is the
    // whole user key (prefix bytes 0), preserving the historical format;
    // with a router it is the sharder key, so every key of one routing group
    // (e.g. one GaussDB table) follows the same hash path.
    const uint32_t kCfId = 1;
    PutFixed32(&buf, kCfId);
    const Slice route_key = ExtractPrefix(user_key);
    buf.append(route_key.data(), route_key.size());
    const uint64_t h = Hash64(buf, path_hash_seed_);
    // Stage s has f^s partitions; stage0 was handled above.
    uint64_t v = h;
    uint64_t part = 0;
    for (uint32_t i = 0; i < stage; i++) {
      part *= fanout_;
      part += v % fanout_;
      v /= fanout_;
    }
    return part;
  }
  // Ordered-prefix: binary search the stage range table.
  const Slice p = ExtractPrefix(user_key);
  const auto& ranges = stage_ranges_[stage];
  // Find first range whose largest_exclusive > prefix.
  uint64_t lo = 0, hi = ranges.size() - 1;
  while (lo < hi) {
    const uint64_t mid = lo + (hi - lo) / 2;
    const KeyRange& kr = ranges[mid];
    bool prefix_at_or_after_range_end =
        !kr.has_largest || p.compare(kr.largest_exclusive) >= 0;
    if (prefix_at_or_after_range_end) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

uint64_t PartitionMap::BottomChildIndex(uint32_t stage, uint64_t partition,
                                        uint32_t child) const {
  assert(mode_ == PathAssignmentMode::kOrderedPrefix);
  assert(stage + 1 == non_bottom_stages_ || stage == non_bottom_stages_ - 1);
  const uint64_t count = StagePartitionCount(stage);
  if (stage + 1 == non_bottom_stages_) return partition;
  const uint64_t g = fanout_pow_h_ / count;
  const uint64_t base = partition * g;
  const uint64_t sub = g / fanout_;
  return base + child * sub;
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
  if (!GetVarint32(&s, &n)) {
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
  if (out->mode_ == PathAssignmentMode::kOrderedPrefix) {
    for (uint32_t nb = 1; nb <= 8 && out->uniform_split_bytes_ == 0;
         ++nb) {
      bool uniform = true;
      for (uint32_t i = 0; i < n; ++i) {
        if (out->bottom_splits_[i] != EncodeBeBytes(i + 1, nb)) {
          uniform = false;
          break;
        }
      }
      if (uniform) out->uniform_split_bytes_ = nb;
    }
  }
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

Status PartitionMap::ValidateAgainst(const PartitionMap& persisted) const {
  if (fanout_ != persisted.fanout_ ||
      non_bottom_stages_ != persisted.non_bottom_stages_ ||
      mode_ != persisted.mode_ ||
      ordered_prefix_bytes_ != persisted.ordered_prefix_bytes_ ||
      path_hash_seed_ != persisted.path_hash_seed_ ||
      route_router_name_ != persisted.route_router_name_ ||
      route_router_config_ != persisted.route_router_config_) {
    return Status::InvalidArgument(
        "epoch slab: path map options differ from persisted config");
  }
  if (bottom_splits_ != persisted.bottom_splits_) {
    return Status::InvalidArgument(
        "epoch slab: persisted partition boundaries differ");
  }
  return Status::OK();
}

std::string PartitionMap::DebugString() const {
  char buf[256];
  std::snprintf(buf, sizeof(buf),
                "PartitionMap{mode=%d f=%u H=%u bottom_ranges=%llu v=%llu "
                "router=%s}",
                static_cast<int>(mode_), fanout_, non_bottom_stages_,
                (unsigned long long)fanout_pow_h_, (unsigned long long)version_,
                route_router_name_.empty() ? "-"
                                           : route_router_name_.c_str());
  return buf;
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
