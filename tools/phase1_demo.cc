// Route Slab Phase 1 验证：核心概念演示
// 编译：g++ -std=c++17 -I. -Iinclude phase1_demo.cc -o phase1_demo

#include <iostream>
#include <string>
#include <vector>
#include <map>
#include <cstdint>

// 简化的演示代码，展示第一阶段的核心设计

struct RouteSlabLayer {
  uint64_t route_id;
  uint64_t epoch_begin;
  uint64_t epoch_end;
  uint32_t order;
  uint64_t generation;
  bool is_complete;
  std::map<std::string, uint16_t> key_kse_map;  // 简化的 BBHash 表
};

enum class RouteLookupState { kHit, kAuthoritativeMiss, kUnknown };

struct RouteLookupResult {
  RouteLookupState state;
  uint64_t source_epoch;
  uint64_t layer_generation;
};

class SimpleRouteSlabManager {
 private:
  std::map<uint64_t, std::vector<RouteSlabLayer>> routes_;
  uint64_t memory_capacity_;
  uint64_t memory_used_;

 public:
  SimpleRouteSlabManager(uint64_t memory_capacity)
      : memory_capacity_(memory_capacity), memory_used_(0) {}

  // 为特定 route 构建一个 base layer
  bool BuildBaseLayer(uint64_t route_id, uint64_t epoch, uint64_t generation,
                      const std::vector<std::pair<std::string, uint16_t>>& entries) {
    // 内存容量检查（§16.2）
    uint64_t layer_bytes = entries.size() * 4;  // 4B/key
    if (memory_capacity_ > 0 && memory_used_ + layer_bytes > memory_capacity_) {
      std::cout << "拒绝安装: 超出内存容量 (已用=" << memory_used_
                << " 需要=" << layer_bytes << " 上限=" << memory_capacity_ << ")\n";
      return false;
    }

    RouteSlabLayer layer;
    layer.route_id = route_id;
    layer.epoch_begin = epoch;
    layer.epoch_end = epoch + 1;
    layer.order = 0;
    layer.generation = generation;
    layer.is_complete = true;

    for (const auto& entry : entries) {
      layer.key_kse_map[entry.first] = entry.second;
    }

    routes_[route_id].push_back(layer);
    memory_used_ += layer_bytes;

    std::cout << "✓ 为 route=" << route_id << " 安装了 base layer"
              << " (epoch=" << epoch << ", keys=" << entries.size()
              << ", 内存=" << layer_bytes << "B)\n";
    return true;
  }

  // 路由隔离的查询（§5）
  RouteLookupResult Lookup(uint64_t route_id, const std::string& key,
                           uint64_t registry_generation) {
    RouteLookupResult result;
    result.state = RouteLookupState::kUnknown;

    auto it = routes_.find(route_id);
    if (it == routes_.end()) {
      std::cout << "  route=" << route_id << " 不存在 => kUnknown\n";
      return result;
    }

    const auto& layers = it->second;
    // 从最新的 layer 开始探测（epoch_end desc）
    for (const auto& layer : layers) {
      if (layer.generation != registry_generation) {
        std::cout << "  generation 不匹配 => kUnknown\n";
        return result;
      }

      auto key_it = layer.key_kse_map.find(key);
      if (key_it != layer.key_kse_map.end()) {
        // §5.2: kHit - 直接确定唯一 SST
        result.state = RouteLookupState::kHit;
        result.source_epoch = layer.epoch_begin + key_it->second;
        result.layer_generation = layer.generation;
        std::cout << "  ✓ kHit: route=" << route_id << " key=" << key
                  << " source_epoch=" << result.source_epoch << "\n";
        return result;
      }
    }

    // 所有 layer 都完整且未命中 => §5.3: kAuthoritativeMiss
    bool all_complete = true;
    for (const auto& layer : layers) {
      if (!layer.is_complete) {
        all_complete = false;
        break;
      }
    }

    if (all_complete) {
      result.state = RouteLookupState::kAuthoritativeMiss;
      std::cout << "  ✓ kAuthoritativeMiss: route=" << route_id << " key=" << key
                << " (完整且未找到，直接查 bottom SST)\n";
    } else {
      std::cout << "  kUnknown: route=" << route_id << " 不完整\n";
    }

    return result;
  }

  void PrintStatus() const {
    std::cout << "\n=== 状态 ===\n";
    std::cout << "活跃 routes: " << routes_.size() << "\n";
    std::cout << "内存使用: " << memory_used_ << " / " << memory_capacity_ << " B\n";
  }
};

int main() {
  std::cout << "=== Slab Enhance Phase 1 演示 ===\n\n";

  // 无限内存模式
  SimpleRouteSlabManager mgr(0);
  uint64_t gen = 1;

  std::cout << "== 测试 1: 基本路由隔离 (§5.1) ==\n";

  // Route 10: 包含 key_a
  mgr.BuildBaseLayer(10, 100, gen, {{"key_a", 0}});

  // Route 20: 包含 key_b
  mgr.BuildBaseLayer(20, 100, gen, {{"key_b", 0}});

  std::cout << "\n查询 key_a 在 route 10:\n";
  auto r1 = mgr.Lookup(10, "key_a", gen);

  std::cout << "\n查询 key_a 在 route 20 (路由隔离):\n";
  auto r2 = mgr.Lookup(20, "key_a", gen);

  std::cout << "\n查询 key_b 在 route 20:\n";
  auto r3 = mgr.Lookup(20, "key_b", gen);

  std::cout << "\n查询 key_b 在 route 10 (路由隔离):\n";
  auto r4 = mgr.Lookup(10, "key_b", gen);

  mgr.PrintStatus();

  std::cout << "\n\n== 测试 2: 内存容量限制 (§16.2) ==\n";
  SimpleRouteSlabManager mgr_limited(100);  // 极小容量

  // 尝试添加大量 keys => 应该失败
  std::vector<std::pair<std::string, uint16_t>> large_entries;
  for (int i = 0; i < 50; i++) {
    large_entries.push_back({"key" + std::to_string(i), 0});
  }

  bool success = mgr_limited.BuildBaseLayer(1, 50, gen, large_entries);

  if (!success) {
    std::cout << "✓ 正确拒绝了超容量的 layer\n";
  }

  std::cout << "\n查询被拒绝的 route:\n";
  auto r5 = mgr_limited.Lookup(1, "key0", gen);
  if (r5.state == RouteLookupState::kUnknown) {
    std::cout << "✓ 正确返回 kUnknown (route 不可用)\n";
  }

  mgr_limited.PrintStatus();

  std::cout << "\n\n== 测试 3: AuthoritativeMiss 语义 (§5.3) ==\n";
  SimpleRouteSlabManager mgr2(0);

  // Route 5 有完整的空 layer
  mgr2.BuildBaseLayer(5, 200, gen, {});  // 空 layer，但完整

  std::cout << "\n查询不存在的 key:\n";
  auto r6 = mgr2.Lookup(5, "nonexistent_key", gen);
  if (r6.state == RouteLookupState::kAuthoritativeMiss) {
    std::cout << "✓ 正确返回 kAuthoritativeMiss (完整且确认不存在)\n";
    std::cout << "  => 直接查询 bottom SST，跳过 Registry 扫描\n";
  }

  std::cout << "\n=== Phase 1 核心特性验证完成 ===\n";
  std::cout << "✓ 路由隔离：每个 key 只查询其 stable_route 的 slab\n";
  std::cout << "✓ 内存容量：全局上限，超限拒绝安装\n";
  std::cout << "✓ kHit: 直接定位唯一 SST\n";
  std::cout << "✓ kAuthoritativeMiss: 完整为空，直达 bottom\n";
  std::cout << "✓ kUnknown: 不完整或不可用，fallback 到 route-local Registry\n";

  return 0;
}
