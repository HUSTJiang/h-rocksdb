#include "table/epoch_slab/route_state_manager.h"

#include <algorithm>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

uint64_t RouteStateManager::NextGrowCapacity(uint64_t current_capacity) const {
  const uint64_t factor = env_.growth_factor == 0 ? 2 : env_.growth_factor;
  if (current_capacity == 0) {
    return env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  }
  if (current_capacity > (1ull << 62) / factor) return current_capacity;
  return current_capacity * factor;
}

uint64_t RouteStateManager::ShrinkTargetCapacity(uint64_t current_capacity,
                                                 uint64_t live_entries) const {
  // Strict resize semantics (docs/epoch_simple_unified_design.md "扩缩容"
  // step 3 and the 验收 list): "grow 使用当前容量乘 2，shrink 使用当前容量除 2"
  // and "shrink：候选容量严格为旧容量的一半（不低于最小 tier）". The target is
  // therefore exactly one halving, never a multi-step descent that would land
  // on an arbitrary deeper tier chosen from the live entry count: capacity is
  // committed metadata, not a value re-derived per resize. The C0 floor is the
  // only bound; the trigger (current > C0 and load < 35%) guarantees that the
  // halved table stays under the 70% load ceiling.
  const uint64_t c0 = env_.initial_capacity == 0 ? 65536 : env_.initial_capacity;
  if (current_capacity <= c0 || live_entries * 100 >= current_capacity * 35) {
    return 0;
  }
  const uint64_t target = std::max<uint64_t>(c0, current_capacity / 2);
  return target < current_capacity ? target : 0;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
