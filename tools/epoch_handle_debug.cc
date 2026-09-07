// Debug: dump live route file layout (locator image, bottom list, route
// partition files) for route 0. Matches files against sst_dump ground truth.
// Usage: epoch_handle_debug <epoch_db>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "table/epoch_slab/handle_types.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {
Options EpochOptions() {
  Options o;
  o.create_if_missing = false;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 4194304;
  o.target_file_size_base = 4194304;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 400000000;
  o.epoch_slab_options.slab_memory_capacity_bytes = 0;
  o.epoch_slab_options.route_capacity_limit = 0;
  o.epoch_slab_options.route_initial_capacity = 524288;
  o.epoch_slab_options.route_target_load_factor_pct = 90;
  o.epoch_slab_options.enable_epoch_prestage_buffer = true;
  o.epoch_slab_options.prestage_cuckoo_initial_capacity = 262144;
  o.epoch_slab_options.target_file_size = 4194304;
  o.epoch_slab_options.slab_align_tags = true;
  return o;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    fprintf(stderr, "usage: %s <epoch_db>\n", argv[0]);
    return 2;
  }
  DB* raw = nullptr;
  Status s = DB::Open(EpochOptions(), argv[1], &raw);
  if (!s.ok()) {
    fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> db(raw);
  auto* impl = static_cast<DBImpl*>(db.get());
  EpochEngine* engine = impl->epoch_engine();
  auto snap = engine->current_snapshot();
  const uint64_t route = 0;
  const RouteState* rs = snap->route_state(route);
  fprintf(stderr, "route=%llu trust=%d has_handle=%d gen=%llu\n",
          (unsigned long long)route, rs ? (int)rs->trust_state : -1,
          rs && rs->handle ? 1 : 0,
          rs ? (unsigned long long)rs->generation : 0);
  if (rs != nullptr && rs->handle != nullptr &&
      rs->handle->locator != nullptr) {
    const LocatorDirectory* loc = rs->handle->locator.get();
    fprintf(stderr, "locator_size=%u next_handle=%u\n", loc->size(),
            rs->handle->next_handle);
    for (uint32_t h = 1; h <= loc->size(); ++h) {
      const HandleLocatorEntry& e = loc->Get(h);
      if (e.state == HandleLocatorState::kFile) {
        fprintf(stderr, "  loc h=%u -> file=%llu\n", h,
                (unsigned long long)e.file_number);
      }
    }
  }
  fprintf(stderr, "bottom_files:");
  for (const auto& ref : snap->BottomFiles(route))
    fprintf(stderr, " %llu", (unsigned long long)ref.file_number);
  fprintf(stderr, "\nprestage_slots:");
  for (const auto& sl : snap->PrestageSlots())
    fprintf(stderr, " %llu", (unsigned long long)sl.file_number);
  fprintf(stderr, "\n");
  for (uint32_t level = 0; level < snap->num_levels(); ++level) {
    const uint64_t p = snap->PathPartition(route, level);
    fprintf(stderr, "L%u partition=%llu files(oldest-first):", level,
            (unsigned long long)p);
    for (const auto& ref : snap->PartitionFiles(level, p))
      fprintf(stderr, " %llu", (unsigned long long)ref.file_number);
    fprintf(stderr, "\n");
  }
  db->Close();
  return 0;
}
