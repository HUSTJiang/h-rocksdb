// Bind the authors' on-disk Arce code and its own Level policy to our
// 32-byte / 80-byte clients. The shared library exports only the e2_* ABI.
#include "adapter.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "rocksdb/db.h"
#include "rocksdb/arce_dynamic_compaction.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/listener.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/options.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/table.h"
#include "rocksdb/version.h"

namespace {
namespace db = ROCKSDB_NAMESPACE;
using Controller = db::ArceDynamicCompaction::ArceCompactionController;
static_assert(ROCKSDB_MAJOR==11 && ROCKSDB_MINOR==2 && ROCKSDB_PATCH==0);
constexpr int kBuffer=4<<20;
constexpr int kEntry=32+80;

void insist(bool ok) {
  if (!ok) std::abort();
}
bool checked(const db::Status& status) {
  if (status.ok()) return true;
  std::fprintf(stderr,"DB: %s\n",status.ToString().c_str());
  return false;
}

struct Jobs final : db::EventListener {
  std::atomic<unsigned> runs{0},flushes{0};
  const char* Name() const override { return "CountCompletedJobs"; }
  void OnCompactionCompleted(db::DB*,const db::CompactionJobInfo& job) override {
    insist(checked(job.status));
    ++runs;
  }
  void OnFlushCompleted(db::DB*,const db::FlushJobInfo&) override {
    ++flushes;
  }
};

struct Store {
  std::shared_ptr<Controller> controller;
  std::shared_ptr<Jobs> jobs=std::make_shared<Jobs>();
  std::unique_ptr<db::DB> dbp;
  std::vector<db::ColumnFamilyHandle*> handles;
  std::string policy, task;
  bool loading=false;
  unsigned reads=0, updates=0;
  db::ColumnFamilyHandle* index() const { return handles.at(1); }

  void Target() {
    updates=task=="A" ? 50 : (task=="B" ? 5 : 0);
    reads=100-updates;
    if (!controller) return;
    if (updates) {
      controller->SetWorkloadProportions(0.0,updates/100.,reads/100.);
    } else {
      // The ratio helper maps zero updates to {0,0,0}. Supply an all-read
      // window of one memtable's nominal capacity via the count API.
      controller->SetWorkload(0,0,kBuffer/kEntry);
    }
  }

  // At the load-to-run transition refresh the controller from actual logical
  // runs. The branch also updates these settings internally in GetBestAction.
  void Refresh() {
    if (!controller) return;
    std::vector<db::LiveFileMetaData> files;
    dbp->GetLiveFilesMetaData(&files);
    std::map<int,std::map<uint64_t,int64_t>> levels;
    for (const auto& f : files) {
      if (f.column_family_name!="index") continue;
      const auto id=(f.level==0 || !f.sorted_run_id) ? f.file_number : f.sorted_run_id;
      levels[f.level][id]+=f.size;
    }
    if (levels.empty()) return;
    db::ArceDynamicCompaction::TreeState state;
    state.level_runs.resize(levels.rbegin()->first+1);
    for (const auto& [level,runs] : levels) {
      auto& target=state.level_runs[level];
      for (auto i=runs.rbegin();i!=runs.rend();++i) target.push_back(i->second);
      if (level) std::sort(target.begin(),target.end(),std::greater<int64_t>());
      state.total_runs+=static_cast<int>(runs.size());
      state.max_level_runs=std::max(state.max_level_runs,static_cast<int>(runs.size()));
    }
    const auto [r,u,p]=controller->GetWorkload();
    // Use immutable setup values. The picker may concurrently refresh buffer_size.
    controller->SetMc(db::ArceDynamicCompaction::FindBestMcParallel(
        state,kBuffer,r,u,p,0,controller->mc_search_len,
        controller->remaining_window_cnt,1));
    controller->latest_run_num.store(state.total_runs);
  }
  ~Store() {
    if (!dbp) return;
    std::vector<db::LiveFileMetaData> files;
    dbp->GetLiveFilesMetaData(&files);
    std::set<std::pair<int,uint64_t>> runs;
    int count=0, labeled=0;
    for (const auto& f : files) {
      if (f.column_family_name!="index") continue;
      count++;
      if (f.sorted_run_id) ++labeled;
      const auto id=f.level && f.sorted_run_id ? f.sorted_run_id : f.file_number;
      runs.emplace(f.level,id);
    }
    for (auto* h:handles) insist(checked(dbp->DestroyColumnFamilyHandle(h)));
    insist(checked(dbp->Close()));
    dbp.reset();
    const auto m=controller ? controller->GetMc() : std::make_pair(0,0);
    const auto weights=controller ? controller->GetWorkload() : std::make_tuple(0,0,0);
    std::fprintf(stderr,
        "v11 style=%s task=%s load=%d reads=%u updates=%u weights=%d,%d,%d "
        "m=%d c=%d flush=%u merge=%u files=%d runs=%zu labeled=%d\n",
        policy.c_str(),task.c_str(),int(loading),reads,updates,std::get<0>(weights),
        std::get<1>(weights),std::get<2>(weights),m.first,m.second,jobs->flushes.load(),
        jobs->runs.load(),count,runs.size(),labeled);
  }
};
struct Worker {
  Store* store;
  db::ReadOptions read;
  db::WriteOptions write;
  db::PinnableSlice value;
};
} // namespace

void* e2_open(const char* path,int create) {
  auto s=std::make_unique<Store>();
  insist(std::getenv("MATCHED_POLICY") && std::getenv("ARCE_TASK"));
  s->task=std::getenv("ARCE_TASK");
  s->policy=std::getenv("MATCHED_POLICY");
  s->loading=create;
  insist(s->task=="db" || s->task=="C" || s->task=="B" || s->task=="A");
  insist(s->policy=="arce" || s->policy=="level");
  db::Options o;
  o.create_if_missing=create;
  o.create_missing_column_families=create;
  o.error_if_exists=create;
  o.compression=db::kNoCompression;
  o.allow_concurrent_memtable_write=false;
  o.allow_mmap_reads=true;
  o.max_open_files=-1;
  o.write_buffer_size=o.target_file_size_base=kBuffer;
  o.max_write_buffer_number=8;
  o.max_bytes_for_level_base=16U<<20;
  o.max_bytes_for_level_multiplier=4;
  o.level_compaction_dynamic_level_bytes=false;
  o.IncreaseParallelism(1);
  o.max_background_jobs=1;
  db::BlockBasedTableOptions b;
  b.block_size=1024;
  b.block_restart_interval=4;
  b.no_block_cache=true;
  b.cache_index_and_filter_blocks=false;
  b.filter_policy.reset(db::NewBloomFilterPolicy(10,false));
  o.table_factory.reset(db::NewBlockBasedTableFactory(b));
  o.listeners.emplace_back(s->jobs);
  db::ColumnFamilyOptions empty(o);
  o.prefix_extractor.reset(db::NewNoopTransform());
  o.memtable_whole_key_filtering=true;
  o.memtable_prefix_bloom_size_ratio=.02;
  o.memtable_factory.reset(db::NewHashLinkListRepFactory(32768,0,4096,false,32));
  if (s->policy=="arce") {
    s->controller=std::make_shared<Controller>();
    s->controller->SetBufferSize(kBuffer);
    s->controller->SetEntrySize(kEntry);
    s->controller->parallel_factor=1;
    o.compaction_style=db::kCompactionStyleArce;
    o.arce_compaction_controller=s->controller;
    o.level0_file_num_compaction_trigger=1000000;
    o.level0_slowdown_writes_trigger=1000000;
    o.level0_stop_writes_trigger=1000000;
  } else {
    o.compaction_style=db::kCompactionStyleLevel;
  }
  // The post-load workload is known before building this database. A pure
  // update forecast assigns zero read benefit to every compaction. With that
  // forecast the dynamic policy can stall its own loader indefinitely.
  s->Target();
  if (!checked(db::DB::Open(o,path,{{db::kDefaultColumnFamilyName,empty},
                 {"index",db::ColumnFamilyOptions(o)}},&s->handles,&s->dbp))) return nullptr;
  const auto actual=s->dbp->GetOptions(s->index());
  insist(actual.compaction_style==o.compaction_style &&
         actual.arce_compaction_controller==s->controller &&
         !actual.allow_concurrent_memtable_write && !actual.manual_wal_flush &&
         !actual.disable_auto_compactions && actual.allow_mmap_reads &&
         actual.write_buffer_size==kBuffer && actual.memtable_whole_key_filtering &&
         actual.memtable_prefix_bloom_size_ratio==.02 && actual.max_background_jobs==1 &&
         std::strcmp(actual.memtable_factory->Name(),"HashLinkListRepFactory")==0);
  std::fprintf(stderr,"E2 index=BlockBasedTable mmap=1 bloom_native=10 cache_mib=0 "
               "wb_mib=4 wal=1 sync=0\nsetting=small block=1024 interval=4 manual=0 hash=1\n");
  return s.release();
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
  return checked(w->store->dbp->Put(w->write,w->store->index(),
    db::Slice(reinterpret_cast<const char*>(key),32),db::Slice(reinterpret_cast<const char*>(value),80)))?1:-1;
}
int e2_get(void* worker,const unsigned char* key,unsigned char* out) {
  auto* w=static_cast<Worker*>(worker);
  w->value.Reset();
  db::Status s=w->store->dbp->Get(w->read,w->store->index(),db::Slice(reinterpret_cast<const char*>(key),32),&w->value);
  if (s.IsNotFound()) return 0;
  if (!checked(s)||w->value.size()!=80) return -1;
  std::memcpy(out,w->value.data(),80);
  return 1;
}
int e2_drain(void* db) {
  auto* s=static_cast<Store*>(db);
  if (!checked(s->dbp->FlushWAL(false))) return -1;
  if (s->loading) {
    s->Target();
    s->Refresh();
  }
  db::FlushOptions f;
  f.wait=true;
  if (!checked(s->dbp->Flush(f,s->index()))) return -1;
  db::WaitForCompactOptions wait;
  wait.timeout=std::chrono::minutes(3);
  wait.wait_for_purge=true;
  return checked(s->dbp->WaitForCompact(wait)) ? 1 : -1;
}
