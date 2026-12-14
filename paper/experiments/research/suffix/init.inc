
  using namespace posbench;
  const auto round_index = std::stoul(std::getenv("ROUTE_ORDER"));
  const auto rep_count = std::stoul(std::getenv("ROUTE_REPETITIONS"));
  Require(round_index < 6 && rep_count >= 1 && rep_count <= 256, "bad order/repeat");
  std::array<std::shared_ptr<posbench::Arena>, 3> arenas;
  for (auto& arena : arenas) arena = std::make_shared<posbench::Arena>();
  Meter pm;
  Caps cached;
  std::array<Files, 4> prior;
  std::array<uint64_t, 3> edit_ns{}, checked{}, clean{}, retired{}, hints{};
  uint64_t edits = 0;
