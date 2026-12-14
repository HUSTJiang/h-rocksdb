#include "boundaries.h"
#include "db/epoch/epoch_config.h"
#include "db/epoch/partition_map.h"
#include <cstdio>
#include <stdexcept>
namespace ep = rk::epoch;
static void test(bool ok) {
  if (!ok) throw std::logic_error("partition check");
}
static void contains(const ep::KeyRange& bounds, const std::string& key) {
  test(!bounds.has_smallest || key >= bounds.smallest);
  test(!bounds.has_largest || key < bounds.largest_exclusive);
}
int main() {
  rk::EpochSlabOptions opts;
  opts.fanout = 4;
  opts.non_bottom_stages = 3;
  auto cuts = id_splits();
  auto router = std::make_shared<OrderedBoundaries>(cuts);
  opts.route_router = router;
  ep::PartitionMap a,b;
  test(ep::PartitionMap::Create(opts,&a).ok());
  std::string raw;
  a.Encode(&raw);
  test(ep::PartitionMap::Decode(raw,&b).ok());
  std::string again;
  b.Encode(&again);
  test(raw == again);
  uint64_t checks = 0;
  for (auto* m : {&a,&b}) {
    for (auto n : {uint64_t{0}, UINT64_MAX})
      test(m->AssignBottom(native_key(n)) == (n >> 60));
    for (uint64_t i = 1; i < 16; ++i) {
      for (int offset = -1; offset <= 1; ++offset) {
        auto k = native_key((i << 60) + offset);
        unsigned r = i - (offset < 0);
        test(m->AssignStableRoute(k) == r);
        contains(m->BottomRange(r), k);
        for (unsigned s = 0; s < 3; ++s)
          contains(m->StageRange(s,m->PathForRoute(r,s)), k);
        ++checks;
      }
    }
    test(m->AssignStableRoute("") == 0);
    test(m->AssignStableRoute("v") == 15);
  }
  const auto& cmp = *rk::BytewiseComparator();
  test(router->ValidateComparator(cmp).ok());
  test(router->ValidateComparator(*rk::ReverseBytewiseComparator()).IsInvalidArgument());
  std::string config;
  test(ep::EncodeEpochConfig(1,opts,cmp,&config).ok());
  test(ep::ValidateEpochConfig(config,1,opts,cmp).ok());
  for (int which=0; which<5; ++which) {
    auto wrong = cuts;
    if (which == 0) wrong.pop_back();
    if (which == 1) wrong.push_back("z");
    if (which == 2) wrong.front() = "";
    if (which == 3) wrong[5] = wrong[4];
    if (which == 4) std::swap(wrong[13],wrong[14]);
    opts.route_router = std::make_shared<OrderedBoundaries>(wrong);
    test(ep::PartitionMap::Create(opts,&b).IsInvalidArgument());
  }
  cuts[3].append(1, '\0');
  opts.route_router = std::make_shared<OrderedBoundaries>(cuts);
  test(ep::ValidateEpochConfig(config,1,opts,cmp).IsInvalidArgument());
  opts.route_router.reset();
  test(ep::ValidateEpochConfig(config,1,opts,cmp).IsInvalidArgument());
  std::printf("checked=%llu bad_splits=5 config_mismatches=2\n",
              static_cast<unsigned long long>(checks));
}
