#include "adapter.h"
#include "leveldb/cache.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "db/db_impl.h"
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>

// Delegate to LevelDB's normal single-worker scheduler and count outstanding
// work so the final memtable flush can be followed by a natural drain.
class ObservedEnv final : public leveldb::EnvWrapper {
 public:
  ObservedEnv() : leveldb::EnvWrapper(leveldb::Env::Default()) {}
  void Schedule(void (*fn)(void*), void* arg) override {
    {
      std::lock_guard<std::mutex> lock(mu_);
      ++pending_;
      ++scheduled_;
    }
    target()->Schedule(&Execute, new Task{this, fn, arg});
  }
  bool Drain() {
    std::unique_lock<std::mutex> lock(mu_);
    return idle_.wait_for(lock, std::chrono::minutes(3),
                          [this] { return pending_ == 0; });
  }
  unsigned Scheduled() {std::lock_guard<std::mutex> lock(mu_);return scheduled_;}
 private:
  struct Task { ObservedEnv* env; void (*fn)(void*); void* arg; };
  static void Execute(void* arg) {
    std::unique_ptr<Task> t(static_cast<Task*>(arg));
    t->fn(t->arg);
    std::lock_guard<std::mutex> lock(t->env->mu_);
    if (--t->env->pending_==0) t->env->idle_.notify_all();
  }
  unsigned pending_ = 0;
  unsigned scheduled_ = 0;
  std::mutex mu_;
  std::condition_variable idle_;
};
struct Store {
  ObservedEnv env;
  std::unique_ptr<const leveldb::FilterPolicy> filter;
  std::unique_ptr<leveldb::Cache> cache;
  std::unique_ptr<leveldb::DB> db;
};
struct Worker { Store* s; leveldb::ReadOptions ro; leveldb::WriteOptions wo; std::string value; };
static bool Ok(const leveldb::Status& s) {
  if(s.ok()) return true;
  std::fprintf(stderr,"leveldb: %s\n",s.ToString().c_str());
  return false;
}
void* e2_open(const char* path,int create) {
  auto s=std::make_unique<Store>();
  int cache=std::atoi(std::getenv("LEVEL_CACHE_MIB")),restart=std::atoi(std::getenv("LEVEL_RESTART"));
  s->filter.reset(leveldb::NewBloomFilterPolicy(10));s->cache.reset(leveldb::NewLRUCache(size_t(cache)<<20));
  leveldb::Options o; o.create_if_missing=create;o.error_if_exists=create;
  o.compression=leveldb::kNoCompression;o.write_buffer_size=4U<<20;o.max_file_size=4U<<20;
  o.block_size=4096;o.block_restart_interval=restart;o.max_open_files=1000;
  o.filter_policy=s->filter.get();o.block_cache=s->cache.get();o.env=&s->env;
  leveldb::DB* db=nullptr;if(!Ok(leveldb::DB::Open(o,path,&db))) return nullptr;
  s->db.reset(db);
  std::fprintf(stderr,"leveldb restart=%d cache_mib=%d bloom=10 checksum=1 wal=1 sync=0\n",restart,cache);
  return s.release();
}
void e2_close(void* p) {
  std::unique_ptr<Store> s(static_cast<Store*>(p));
  if(!s->env.Drain())std::abort();
  std::fprintf(stderr,"leveldb completed_bg_tasks=%u",s->env.Scheduled());
  for(int i=0;i<7;++i) {
    std::string count;
    if(!s->db->GetProperty("leveldb.num-files-at-level"+std::to_string(i),&count))std::abort();
    std::fprintf(stderr," L%d=%s",i,count.c_str());
  }
  std::fputc('\n',stderr);
}
void* e2_thread(void* p) {
  auto w=std::make_unique<Worker>();w->s=static_cast<Store*>(p);
  w->ro.verify_checksums=true;w->value.reserve(80);return w.release();
}
void e2_unthread(void* p) { delete static_cast<Worker*>(p); }
int e2_put(void* p,const unsigned char* key,const unsigned char* value) {
  auto w=static_cast<Worker*>(p);
  return Ok(w->s->db->Put(w->wo,leveldb::Slice(reinterpret_cast<const char*>(key),32),
                          leveldb::Slice(reinterpret_cast<const char*>(value),80)))?1:-1;
}
int e2_get(void* p,const unsigned char* key,unsigned char* out) {
  auto w=static_cast<Worker*>(p);
  auto status=w->s->db->Get(w->ro,leveldb::Slice(reinterpret_cast<const char*>(key),32),&w->value);
  if(status.IsNotFound())return 0;
  if(!Ok(status)||w->value.size()!=80)return -1;
  std::memcpy(out,w->value.data(),80);return 1;
}
int e2_drain(void* p) {
  auto s=static_cast<Store*>(p);
  return Ok(static_cast<leveldb::DBImpl*>(s->db.get())->TEST_CompactMemTable())&&s->env.Drain()?1:-1;
}
