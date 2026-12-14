#include "adapter.h"
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/table.h"
#ifdef ROUTE
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/route_read_table.h"
#endif

namespace rk = ROCKSDB_NAMESPACE;
struct Store {
  rk::DB* db = nullptr;
  std::vector<rk::ColumnFamilyHandle*> handles;
  rk::ColumnFamilyHandle* index() const { return handles.at(1); }
  ~Store() {
    if (!db) return;
    for (auto* handle : handles) {
      if (!db->DestroyColumnFamilyHandle(handle).ok()) std::abort();
    }
    delete db;
  }
};
struct Worker {
  Store* store;
  rk::ReadOptions read;
  rk::WriteOptions write;
  rk::PinnableSlice value;
};
static bool checked(const rk::Status& s) {
  if (s.ok()) return true;
  std::fprintf(stderr,"RocksDB: %s\n",s.ToString().c_str());
  return false;
}
void* e2_open(const char* path,int create) {
  auto store=std::make_unique<Store>();
  rk::Options o;
  o.create_if_missing=create;
  o.create_missing_column_families=create;
  o.error_if_exists=create;
  o.allow_mmap_reads=true;
  o.compression=rk::kNoCompression;
  o.max_open_files=-1;
  o.write_buffer_size=o.target_file_size_base=4U<<20;
  o.max_background_jobs=8;
  o.max_write_buffer_number=8;
  o.max_bytes_for_level_base=16U<<20;
  o.max_bytes_for_level_multiplier=4;
  o.level_compaction_dynamic_level_bytes=false;
  rk::BlockBasedTableOptions b;
  b.block_size=4096;
  b.block_restart_interval=16;
  b.no_block_cache=true;
  b.cache_index_and_filter_blocks=false;
  b.filter_policy.reset(rk::NewBloomFilterPolicy(10,false));
  o.table_factory.reset(rk::NewBlockBasedTableFactory(b));
  rk::ColumnFamilyOptions empty(o);
#ifdef ROUTE
  o.epoch_slab_options.enable_epoch_system=true;
  o.epoch_slab_options.fanout=4;
  o.epoch_slab_options.non_bottom_stages=3;
  o.epoch_slab_options.target_file_size=4U<<20;
  o.disable_auto_compactions=true;
  o.level0_file_num_compaction_trigger=o.level0_slowdown_writes_trigger=o.level0_stop_writes_trigger=1000000;
  rk::RouteReadTableOptions table;
  table.block_size=4096;
  table.hash_keys={31,47,59,71};
  o.table_factory.reset(rk::NewRouteReadTableFactory(table,4));
#endif
  if (!checked(rk::DB::Open(o,path,{{rk::kDefaultColumnFamilyName,empty},{"index",rk::ColumnFamilyOptions(o)}},&store->handles,&store->db))) return nullptr;
  std::fprintf(stderr,"E2 index=%s mmap=1 bloom_native=10 cache_mib=0 wb_mib=4 wal=1 sync=0\n",
               store->db->GetOptions(store->index()).table_factory->Name());
  return store.release();
}
void e2_close(void* db) { delete static_cast<Store*>(db); }
void* e2_thread(void* db) {
  auto* w=new Worker;
  w->store=static_cast<Store*>(db);
  return w;
}
void e2_unthread(void* worker) { delete static_cast<Worker*>(worker); }
int e2_put(void* worker,const unsigned char* key,const unsigned char* value) {
  auto* w=static_cast<Worker*>(worker);
  return checked(w->store->db->Put(w->write,w->store->index(),
    rk::Slice(reinterpret_cast<const char*>(key),32),rk::Slice(reinterpret_cast<const char*>(value),VALUE_BYTES)))?1:-1;
}
int e2_get(void* worker,const unsigned char* key,unsigned char* out) {
  auto* w=static_cast<Worker*>(worker);
  w->value.Reset();
  rk::Status s=w->store->db->Get(w->read,w->store->index(),rk::Slice(reinterpret_cast<const char*>(key),32),&w->value);
  if (s.IsNotFound()) return 0;
  if (!checked(s)||w->value.size()!=VALUE_BYTES) return -1;
  std::memcpy(out,w->value.data(),VALUE_BYTES);
  return 1;
}
int e2_drain(void* db) {
  auto* s=static_cast<Store*>(db);
  rk::FlushOptions f;
  f.wait=true;
  if (!checked(s->db->Flush(f,s->index()))) return -1;
#ifdef ROUTE
  auto* engine=static_cast<rk::DBImpl*>(s->db)->epoch_engine();
  return engine&&checked(engine->WaitForCompactionDrain(180000))&&engine->TEST_CoordinatorIdle()?1:-1;
#else
  auto quiet=[&] {
    for (auto prop:{"rocksdb.compaction-pending","rocksdb.mem-table-flush-pending","rocksdb.num-running-compactions",
                    "rocksdb.num-running-flushes","rocksdb.num-immutable-mem-table","rocksdb.background-errors"}) {
      uint64_t n=0;
      if (!s->db->GetIntProperty(s->index(),prop,&n)||n) return false;
    }
    return true;
  };
  auto limit=std::chrono::steady_clock::now()+std::chrono::minutes(3);
  while (std::chrono::steady_clock::now()<limit) {
    if (quiet()) {
      if (!checked(s->db->PauseBackgroundWork())) return -1;
      bool idle=quiet();
      if (!checked(s->db->ContinueBackgroundWork())) return -1;
      if (idle) return 1;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return -1;
#endif
}

int encoding_geometry(void* worker,const unsigned char* key,unsigned char* out,
                      uint64_t* route,uint64_t* candidates,uint64_t* attempts) {
#ifdef ROUTE
  rk::epoch::PointReadTrace trace;
  rk::epoch::ScopedThreadPointReadTrace collect(&trace);
  const int status=e2_get(worker,key,out);
  if(!trace.invoked||!trace.completed||!trace.entered_sst||trace.memtable_terminal)
    return -1;
  *route=trace.route;
  *candidates=trace.canonical_upper_candidates;
  *attempts=trace.upper_attempts;
  return status;
#else
  return -1;
#endif
}
