#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <numeric>
#include <thread>
#include <vector>
#include <algorithm>
#include "core/timer.h"
#include "core/client.h"
#include "rocksdb/db.h"
#include "rocksdb/cache.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/table.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/metadata.h"
#ifdef ROUTE
#include "rocksdb/route_read_table.h"
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#endif
using namespace std;
namespace rk=ROCKSDB_NAMESPACE;
using Clock=chrono::steady_clock;
atomic<uint64_t> ops_cnt[5]{},ops_time[5]{};
void need(bool ok,const string& why){if(!ok)throw runtime_error(why);}
void check(rk::Status s){need(s.ok(),s.ToString());}
struct Config {string db, spec, mode; int n, ops, threads, seed, key, value;};
int parameter(const char* name,int fallback){
  auto value=std::getenv(name);
  return value ? std::stoi(value) : fallback;
}
struct Sample {
  array<uint64_t,3> count{};
  array<array<uint64_t,2001>,3> us{};
  uint64_t digest=1469598103934665603ULL;
  int last=0;
  void trace(const string& k,int op){uint64_t id;memcpy(&id,k.data()+8,8); digest=(digest^(id*5+op))*1099511628211ULL;last=op;}
};
thread_local Sample client_sample;
class Backend:public ycsbc::DB{
 public:
  Config c;
  rk::DB* db=nullptr;
  vector<rk::ColumnFamilyHandle*> handles;
  rk::ColumnFamilyHandle* cf=nullptr;
  array<uint64_t,16> bins{};
  explicit Backend(Config cfg):c(move(cfg)){
    rk::Options o;
    o.create_if_missing=(c.mode=="load");o.create_missing_column_families=o.create_if_missing;
    o.allow_mmap_reads=parameter("YCSB_MMAP",0)!=0;
    o.compression=rk::kNoCompression;o.max_open_files=-1;o.max_background_jobs=4;
    o.write_buffer_size=4<<20;o.target_file_size_base=4<<20;o.max_write_buffer_number=3;
    o.num_levels=7;o.max_bytes_for_level_base=16<<20;o.max_bytes_for_level_multiplier=4;
    o.level_compaction_dynamic_level_bytes=false;
    const int cache_mib=parameter("YCSB_CACHE_MIB",0);
    const int block=parameter("YCSB_BLOCK_BYTES",4096);
    need((cache_mib==0||cache_mib==64)&&(block==4096||block==8192),"unsupported settings");
    const int restart=parameter("YCSB_RESTART",16);
    need(restart==2||restart==4||restart==16,"unsupported restart interval");
    rk::BlockBasedTableOptions b;b.block_size=block;b.block_restart_interval=restart;b.no_block_cache=cache_mib==0;
    if(cache_mib)b.block_cache=rk::NewLRUCache(uint64_t(cache_mib)<<20);
    b.filter_policy.reset(rk::NewBloomFilterPolicy(10,false));
    o.table_factory.reset(rk::NewBlockBasedTableFactory(b));
    rk::ColumnFamilyOptions empty(o);
#ifdef ROUTE
    o.epoch_slab_options.enable_epoch_system=true;
    o.epoch_slab_options.fanout=4;o.epoch_slab_options.non_bottom_stages=3;
    o.epoch_slab_options.target_file_size=4<<20;
    o.disable_auto_compactions=true;o.level0_file_num_compaction_trigger=1000000;o.level0_slowdown_writes_trigger=1000000;o.level0_stop_writes_trigger=1000000;
    need(cache_mib==0,"Route has no DATA block cache");
    rk::RouteReadTableOptions t;t.block_size=block;t.hash_keys={31,47,59,71};
#ifdef ROUTE_CONFIG_RESTART
    o.table_factory.reset(rk::NewRouteReadTableFactory(t,restart));
#else
    need(restart==16,"old Route writer requires restart16");
    o.table_factory.reset(rk::NewRouteReadTableFactory(t));
#endif
#endif
    check(rk::DB::Open(o,c.db,{{rk::kDefaultColumnFamilyName,empty},{"index",rk::ColumnFamilyOptions(o)}},&handles,&db));
    cf=handles.at(1);need(cf->GetName()=="index","missing index CF");
#ifdef ROUTE
    need(static_cast<rk::DBImpl*>(db)->epoch_engine()!=nullptr,"missing epoch engine");
#endif
    cout<<"cf="<<cf->GetName()<<" table="<<db->GetOptions(cf).table_factory->Name()<<endl;
    cout<<"block_bytes="<<block<<" restart_interval="<<restart<<" native_cache_capacity="<<(b.block_cache?b.block_cache->GetCapacity():0)<<" mmap="<<o.allow_mmap_reads<<endl;
  }
  ~Backend(){for(auto* h:handles)check(db->DestroyColumnFamilyHandle(h));delete db;}
  void settle(){
    rk::FlushOptions f;f.wait=true;check(db->Flush(f,cf));
#ifdef ROUTE
    auto* engine=static_cast<rk::DBImpl*>(db)->epoch_engine();
    check(engine->WaitForCompactionDrain(180000)); need(engine->TEST_CoordinatorIdle(),"not idle");
#else
    auto quiet=[&](){for(const auto* prop:{"rocksdb.compaction-pending","rocksdb.mem-table-flush-pending","rocksdb.num-running-compactions","rocksdb.num-running-flushes","rocksdb.num-immutable-mem-table","rocksdb.background-errors"}){uint64_t v;need(db->GetIntProperty(cf,prop,&v),prop);if(v)return false;}return true;};
    auto stop=Clock::now()+chrono::minutes(3);
    while(true){if(quiet()){check(db->PauseBackgroundWork());bool idle=quiet();check(db->ContinueBackgroundWork());if(idle)break;}need(Clock::now()<stop,"native drain timeout");this_thread::sleep_for(chrono::milliseconds(10));}
#endif
  }
  void state(bool verify){
    rk::ColumnFamilyMetaData m;db->GetColumnFamilyMetaData(cf,&m);
    cout<<"sst="<<m.size<<" files="<<m.file_count<<endl;
    if(!verify)return;
    unique_ptr<rk::Iterator> it(db->NewIterator({},cf));uint64_t count=0, digest=1469598103934665603ULL;
    for(it->SeekToFirst();it->Valid();it->Next()){need(int(it->key().size())==c.key&&int(it->value().size())==c.value,"fixture shape");for(auto bytes:{it->key(),it->value()})for(size_t j=0;j<bytes.size();++j)digest=(digest^static_cast<unsigned char>(bytes[j]))*1099511628211ULL;++count;++bins[static_cast<unsigned char>(it->key()[0])>>4];}
    check(it->status());need(count==uint64_t(c.n),"fixture unique count");
    it.reset(db->NewIterator({},handles[0]));it->SeekToFirst();need(!it->Valid(),"default not empty");check(it->status());
    cout<<"verified="<<count<<" fixture_digest="<<digest<<" default_rows=0 prefix16_min="<<*min_element(bins.begin(),bins.end())<<" prefix16_max="<<*max_element(bins.begin(),bins.end())<<endl;
  }
  int Read(const string&,const string& key,const vector<string>*,vector<KVPair>& out)override{
    string v;check(db->Get({},cf,key,&v));need(int(v.size())==c.value,"wrong value length");
    client_sample.trace(key,1);out.emplace_back("field0",move(v));return kOK;
  }
  int Insert(const string&,const string& k,vector<KVPair>& values)override{
    need(int(k.size())==c.key && values.size()==1 && int(values[0].second.size())==c.value,"insert shape");check(db->Put({},cf,k,values[0].second));return kOK;
  }
  int Update(const string& t,const string& k,vector<KVPair>& v)override{client_sample.trace(k,2);return Insert(t,k,v);}
  int Delete(const string&,const string&)override{throw runtime_error("unexpected Delete");}
  int Scan(const string&,const string&,int,const vector<string>*,vector<vector<KVPair>>&)override{throw runtime_error("unexpected Scan");}
};
utils::Properties properties(const Config& c){
  utils::Properties p;ifstream in(c.spec);p.Load(in);
  p.SetProperty("recordcount",to_string(c.n));p.SetProperty("operationcount",to_string(c.ops));p.SetProperty("keylength",to_string(c.key));p.SetProperty("fieldlength",to_string(c.value));p.SetProperty("fieldcount","1");p.SetProperty("insertorder","hashed");
  need(p.GetProperty("requestdistribution")=="zipfian","zipf required");return p;
}
struct ProcessIO{uint64_t read=0,write=0;};
ProcessIO process_io(){
  ifstream io("/proc/self/io");string name;uint64_t n;
  bool saw_r=false,saw_w=false;ProcessIO value;
  while(io>>name>>n){if(name=="read_bytes:"){saw_r=true;value.read=n;}if(name=="write_bytes:"){saw_w=true;value.write=n;}}
  need(saw_r&&saw_w,"missing process IO counters");return value;
}
int main(int argc,char**argv)try{
  need(argc==10,"MODE DB SPEC N OPS THREADS SEED KEY VALUE");
  Config c{argv[2],argv[3],argv[1],stoi(argv[4]),stoi(argv[5]),stoi(argv[6]),stoi(argv[7]),stoi(argv[8]),stoi(argv[9])};
  need(c.n>=256 && c.ops>0&&c.threads>0&&c.ops%c.threads==0&&c.key>=16&&c.value>0,"bad config");
  auto p=properties(c);Backend db(c);
  if(c.mode=="load"){
    utils::Seed(c.seed);ycsbc::CoreWorkload w;w.Init(p);ycsbc::Client client(db,w);
    for(int i=0;i<c.n;++i)need(client.DoInsert(),"failed insert");
    db.settle();db.state(true);return 0;
  }
  if(c.mode=="smoke"){
    utils::Seed(c.seed);ycsbc::CoreWorkload w;w.Init(p);string key=w.NextSequenceKey();
    string old,again;check(db.db->Get({},db.cf,key,&old));
    vector<ycsbc::DB::KVPair> v{{"field0",string(c.value,'Z')}};
    if(old==v[0].second)v[0].second[0]='Q';
    db.Update("usertable",key,v);db.settle();check(db.db->Get({},db.cf,key,&again));need(again==v[0].second&&again!=old,"changed value check");
    need(db.db->Get({},db.handles[0],key,&again).IsNotFound(),"default namespace");
    vector<ycsbc::DB::KVPair> out;bool failed=false;try{db.Read("usertable",string(c.key,'?'),nullptr,out);}catch(const runtime_error& e){failed=string(e.what()).find("NotFound")!=string::npos;}
    need(failed,"missing key did not fail");cout<<"update_readback=pass absent_read_failure=pass"<<endl;return 0;
  }
  need(c.mode=="run","unknown mode");
  const int prewarm=parameter("YCSB_PREWARM",1048576);
  need(prewarm%c.threads==0,"invalid warm workload length");
  auto wp=p;wp.SetProperty("readproportion","1");wp.SetProperty("updateproportion","0");
  vector<thread> warm_threads;
  for(int j=0;j<c.threads;++j)warm_threads.emplace_back([&,j]{
    utils::Seed(11*65537ULL+j);ycsbc::CoreWorkload w;w.Init(wp);ycsbc::Client client(db,w);
    for(int i=0;i<prewarm/c.threads;++i)need(client.DoTransaction(),"warm Get failed");
  });
  for(auto& th:warm_threads)th.join();
  cout<<"same_process_warm_reads="<<prewarm<<endl;
  vector<Sample> samples(c.threads);vector<thread> workers;atomic<int> ready{0};atomic<bool> go{false};
  for(int j=0;j<c.threads;++j)workers.emplace_back([&,j]{
    utils::Seed(c.seed*65537ULL+j);
    ycsbc::CoreWorkload w;w.Init(p);ycsbc::Client client(db,w);++ready;while(!go.load())this_thread::yield();
    for(int i=0;i<c.ops/c.threads;++i){
      auto start=Clock::now();need(client.DoTransaction(),"bad read/update");auto ns=chrono::duration_cast<chrono::nanoseconds>(Clock::now()-start).count();
      ++client_sample.count[client_sample.last];++client_sample.us[client_sample.last][min<long long>(2000,(ns+999)/1000)];
    }
    samples[j]=client_sample;
  });
  while(ready!=c.threads)this_thread::yield();auto io0=process_io();auto t0=Clock::now();go=true;
  for(auto& t:workers)t.join();
  auto dt=chrono::duration<double>(Clock::now()-t0).count();auto io1=process_io();db.state(false);
  cout<<"seconds="<<dt<<" process_read_bytes="<<(io1.read-io0.read)<<" qps="<<fixed<<c.ops/dt;
  uint64_t digest=0;for(const auto&s:samples)digest=digest*31+s.digest;
  cout<<" trace="<<digest;
  for(int k:{1,2}){
    uint64_t n=0;array<uint64_t,2001> h{};for(const auto& s:samples){n+=s.count[k];for(size_t i=0;i<h.size();++i)h[i]+=s.us[k][i];}
    uint64_t acc=0;unsigned int q99=0;
    if(n)for(size_t i=0;i<h.size();++i){acc+=h[i];if(acc*100>=99*n){q99=i;break;}}
    cout<<(k==1?" read=":" update=")<<n<<" p99_us="<<q99<<" over1999="<<h.back();
  }
  cout<<endl;
  for(int j=0;j<c.threads;++j)cout<<"worker="<<j<<" trace="<<samples[j].digest<<" read="<<samples[j].count[1]<<" update="<<samples[j].count[2]<<endl;
  auto drain=Clock::now();db.settle();
  auto io2=process_io();
  cout<<"timed_write_bytes="<<io1.write-io0.write<<" post_timing_write_bytes="<<io2.write-io1.write<<" post_timing_read_bytes="<<io2.read-io1.read<<endl;
  cout<<"after_timing_drain_seconds="<<chrono::duration<double>(Clock::now()-drain).count()<<endl;
  db.state(true);return 0;
}catch(const exception& e){cerr<<e.what()<<endl;return 2;}
