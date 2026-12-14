#include "engine.h"
#include <chrono>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/metadata.h"
#include "rocksdb/table.h"
#ifdef ROUTE
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/route_read_table.h"
#endif

namespace rk = ROCKSDB_NAMESPACE;
struct Engine {
  rk::DB* db = nullptr;
  std::vector<rk::ColumnFamilyHandle*> handles;
  rk::ColumnFamilyHandle* index() { return handles.at(1); }
};
static void check(const rk::Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}
Engine* open_engine(const std::string& path, bool create, int cache_mib, int restart) {
  auto e = std::make_unique<Engine>();
  rk::Options o;
  o.create_if_missing = o.create_missing_column_families = o.error_if_exists = create;
  o.allow_mmap_reads = true;
  o.compression = rk::kNoCompression;
  o.max_open_files = -1;
  o.max_background_jobs = 4;
  o.write_buffer_size = o.target_file_size_base = 4U << 20;
  o.max_write_buffer_number = 3;
  o.num_levels = 7;
  o.max_bytes_for_level_base = 16U << 20;
  o.max_bytes_for_level_multiplier = 4;
  o.level_compaction_dynamic_level_bytes = false;
  rk::BlockBasedTableOptions b;
  b.block_size = 4096;
  b.block_restart_interval = restart;
  b.no_block_cache = cache_mib == 0;
  if (cache_mib) b.block_cache = rk::NewLRUCache(uint64_t(cache_mib) << 20);
  b.filter_policy.reset(rk::NewBloomFilterPolicy(10, false));
  o.table_factory.reset(rk::NewBlockBasedTableFactory(b));
  rk::ColumnFamilyOptions empty(o);
#ifdef ROUTE
  if (cache_mib || restart != 4) throw std::runtime_error("invalid Route settings");
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 3;
  o.epoch_slab_options.target_file_size = 4U << 20;
  o.disable_auto_compactions = true;
  o.level0_file_num_compaction_trigger = o.level0_slowdown_writes_trigger =
      o.level0_stop_writes_trigger = 1000000;
  rk::RouteReadTableOptions t;
  t.block_size = 4096;
  t.hash_keys = {31, 47, 59, 71};
  o.table_factory.reset(rk::NewRouteReadTableFactory(t, restart));
#endif
  check(rk::DB::Open(o, path, {{rk::kDefaultColumnFamilyName, empty},
      {"index", rk::ColumnFamilyOptions(o)}}, &e->handles, &e->db));
  std::cout << "TABLE " << e->db->GetOptions(e->index()).table_factory->Name()
            << " restart=" << restart << " cache_mib=" << cache_mib << std::endl;
  return e.release();
}
void close_engine(Engine* e) {
  for (auto* h : e->handles) check(e->db->DestroyColumnFamilyHandle(h));
  delete e->db;
  delete e;
}
void put_row(Engine* e, const std::string& k, const std::string& v) {
  check(e->db->Put({}, e->index(), k, v));
}
bool get_row(Engine* e, const std::string& k, std::string& v) {
  auto status = e->db->Get({}, e->index(), k, &v);
  if (status.IsNotFound()) return false;
  check(status);
  return true;
}
uint64_t sst_bytes(Engine* e) {
  rk::ColumnFamilyMetaData m;
  e->db->GetColumnFamilyMetaData(e->index(), &m);
  return m.size;
}
void drain_engine(Engine* e) {
  rk::FlushOptions f;
  f.wait = true;
  check(e->db->Flush(f, e->index()));
#ifdef ROUTE
  auto* epoch = static_cast<rk::DBImpl*>(e->db)->epoch_engine();
  if (!epoch) throw std::runtime_error("no epoch coordinator");
  check(epoch->WaitForCompactionDrain(180000));
  if (!epoch->TEST_CoordinatorIdle()) throw std::runtime_error("epoch still busy");
#else
  auto quiet = [&]() {
    for (const auto* prop : {"rocksdb.compaction-pending", "rocksdb.mem-table-flush-pending",
        "rocksdb.num-running-compactions", "rocksdb.num-running-flushes",
        "rocksdb.num-immutable-mem-table", "rocksdb.background-errors"}) {
      uint64_t n;
      if (!e->db->GetIntProperty(e->index(), prop, &n)) throw std::runtime_error(prop);
      if (n) return false;
    }
    return true;
  };
  auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(3);
  while (std::chrono::steady_clock::now() < deadline) {
    if (quiet()) {
      check(e->db->PauseBackgroundWork());
      bool idle = quiet();
      check(e->db->ContinueBackgroundWork());
      if (idle) return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  throw std::runtime_error("upstream drain timeout");
#endif
}
void visit_rows(Engine* e, void* arg, Visitor visitor) {
  std::unique_ptr<rk::Iterator> it(e->db->NewIterator({}, e->handles.at(0)));
  it->SeekToFirst();
  if (it->Valid()) throw std::runtime_error("unexpected default-CF rows");
  check(it->status());
  it.reset(e->db->NewIterator({}, e->index()));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    auto k = it->key(), v = it->value();
    visitor(arg, k.data(), k.size(), v.data(), v.size());
  }
  check(it->status());
}
