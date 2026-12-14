#include "rocksdb/slice_transform.h"
#include "rocksdb/memtablerep.h"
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
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/route_read_table.h"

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
static int setting(const char* name, int low, int high) {
  const char* s=std::getenv(name);
  if (!s || !*s) std::abort();
  char* end=nullptr;
  const auto n=std::strtol(s, &end, 10);
  if (*end || n<low || n>high) std::abort();
  return static_cast<int>(n);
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

  const int wb=setting("RL_BUFFER_MIB", 4, 32);
  const int buckets=setting("RL_BUCKETS", 4096, 524288);
  const bool manual=setting("RL_MANUAL", 0, 1);
  const int block=setting("RL_BLOCK", 256, 4096);
  const int restart=setting("RL_RESTART", 1, 16);
  const bool filter=setting("RL_FILTER", 0, 1);
  // Both policies log every record. Only the manual arm can acknowledge
  // a write before its WAL record reaches the OS.
  o.manual_wal_flush=manual;
  o.memtable_whole_key_filtering=filter;
  o.memtable_prefix_bloom_size_ratio=filter ? .02 : 0.;
  o.allow_concurrent_memtable_write=false;
  o.write_thread_max_yield_usec=100;
  o.max_background_jobs=8;
  o.max_write_buffer_number=8;
  o.max_bytes_for_level_base=16U<<20;
  o.max_bytes_for_level_multiplier=4;
  o.level_compaction_dynamic_level_bytes=false;
  rk::BlockBasedTableOptions b;
  b.block_size=4096;
  b.block_restart_interval=4;
  b.no_block_cache=true;
  b.cache_index_and_filter_blocks=false;
  b.filter_policy.reset(rk::NewBloomFilterPolicy(10,false));
  o.table_factory.reset(rk::NewBlockBasedTableFactory(b));
  rk::ColumnFamilyOptions empty(o);
  o.epoch_slab_options.enable_epoch_system=true;
  o.epoch_slab_options.fanout=4;
  o.epoch_slab_options.non_bottom_stages=3;
  o.epoch_slab_options.target_file_size=4U<<20;
  o.disable_auto_compactions=true;
  o.level0_file_num_compaction_trigger=o.level0_slowdown_writes_trigger=o.level0_stop_writes_trigger=1000000;
  o.write_buffer_size=size_t(wb)<<20;
  o.prefix_extractor.reset(rk::NewNoopTransform());
  o.memtable_factory.reset(rk::NewHashLinkListRepFactory(buckets,0,4096,false,32));
  rk::RouteReadTableOptions table;
  table.block_size=block;
  table.hash_keys={31,47,59,71};
  o.table_factory.reset(rk::NewRouteReadTableFactory(table,restart));
  if (!checked(rk::DB::Open(o,path,{{rk::kDefaultColumnFamilyName,empty},{"index",rk::ColumnFamilyOptions(o)}},&store->handles,&store->db))) return nullptr;
  const auto actual=store->db->GetOptions(store->index());
  if (actual.manual_wal_flush!=manual || actual.write_buffer_size!=o.write_buffer_size ||
      actual.memtable_whole_key_filtering!=filter ||
      actual.memtable_prefix_bloom_size_ratio!=o.memtable_prefix_bloom_size_ratio ||
      actual.enable_pipelined_write || actual.allow_concurrent_memtable_write ||
      actual.write_thread_max_yield_usec!=100 || !actual.enable_write_thread_adaptive_yield ||
      actual.two_write_queues || actual.unordered_write || !actual.allow_mmap_reads ||
      std::strcmp(actual.memtable_factory->Name(),"HashLinkListRepFactory") ||
      !actual.prefix_extractor || std::strcmp(actual.prefix_extractor->Name(),"rocksdb.Noop"))
    std::abort();
  std::fprintf(stderr, "E2 index=%s mmap=1 bloom_native=10 cache_mib=0 wb_mib=%d wal=1 sync=0\n"
               "hash buckets=%d manual=%d block=%d restart=%d filter=%d\n",
               actual.table_factory->Name(), wb, buckets, int(manual), block, restart, int(filter));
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
    rk::Slice(reinterpret_cast<const char*>(key),32),rk::Slice(reinterpret_cast<const char*>(value),80)))?1:-1;
}
int e2_get(void* worker,const unsigned char* key,unsigned char* out) {
  auto* w=static_cast<Worker*>(worker);
  w->value.Reset();
  rk::Status s=w->store->db->Get(w->read,w->store->index(),rk::Slice(reinterpret_cast<const char*>(key),32),&w->value);
  if (s.IsNotFound()) return 0;
  if (!checked(s)||w->value.size()!=80) return -1;
  std::memcpy(out,w->value.data(),80);
  return 1;
}
int e2_drain(void* db) {
  auto* s=static_cast<Store*>(db);
  // Paid on the inclusive clock. FlushWAL(false) is a no-op with
  // automatic submission, and pushes the remaining user buffer otherwise.
  if (!checked(s->db->FlushWAL(false))) return -1;
  rk::FlushOptions f;
  f.wait=true;
  if (!checked(s->db->Flush(f,s->index()))) return -1;
  auto* engine=static_cast<rk::DBImpl*>(s->db)->epoch_engine();
  return engine&&checked(engine->WaitForCompactionDrain(180000))&&engine->TEST_CoordinatorIdle()?1:-1;
}
