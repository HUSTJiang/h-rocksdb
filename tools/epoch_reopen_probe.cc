#include "tools/epoch_tool_db.h"
#include "rocksdb/route_read_table.h"
// Reopen probe: opens an EXISTING epoch DB with the exact
// epoch_insert_stress options (no destroy) and reads a few keys.
// Usage: epoch_reopen_probe <db_path> [key_count_to_probe]
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>

#include "rocksdb/db.h"
#include "rocksdb/options.h"

using namespace ROCKSDB_NAMESPACE;

static Options StressOptions() {
  Options o;
  o.create_if_missing = false;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 4 << 20;
  o.max_write_buffer_number = 3;
  o.level0_slowdown_writes_trigger = 1 << 20;
  o.level0_stop_writes_trigger = 1 << 24;
  o.level0_file_num_compaction_trigger = 1 << 24;
  o.target_file_size_base = 4 << 20;
  o.target_file_size_multiplier = 1;
  o.epoch_slab_options.enable_epoch_system = true;
  RouteReadTableOptions table;
  table.hash_keys = {{13, 29, 47, 71}};
  o.table_factory.reset(NewRouteReadTableFactory(table));

  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 128;
  o.epoch_slab_options.target_file_size = 4 << 20;
  return o;
}

int main(int argc, char** argv) {
  if (argc < 2) {
    fprintf(stderr, "usage: %s <db_path> [probes]\n", argv[0]);
    return 2;
  }
  const std::string path = argv[1];
  const int probes = argc > 2 ? atoi(argv[2]) : 10;
  Options options = StressOptions();
  DB* raw = nullptr;
  Status s = epoch_tools::Open(options, path, &raw);
  if (!s.ok()) {
    fprintf(stderr, "REOPEN_FAIL: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> db(raw);
  int found = 0;
  for (int i = 0; i < probes; ++i) {
    char prefix[32];
    snprintf(prefix, sizeof(prefix), "key%016llx",
             static_cast<unsigned long long>(i));
    std::string key(64, 'x');
    key.replace(0, std::string(prefix).size(), prefix);
    std::string val;
    Status gs = db->Get(ReadOptions(), key, &val);
    if (gs.ok()) ++found;
  }
  fprintf(stderr, "REOPEN_OK found=%d/%d\n", found, probes);
  return 0;
}
