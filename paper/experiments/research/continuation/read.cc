// Cross the restart and continuation rules within one immutable eight-reader DB.
#include "db/db_impl/db_impl.h"
#include "db/epoch/epoch_engine.h"
#include "rocksdb/db.h"
#include "rocksdb/route_read_table.h"
#include "rocksdb/table.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <vector>

extern bool route_resume_proven_owner;
namespace rk = ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;
using Proof = rk::epoch::ReadSourceProjection;
constexpr uint32_t kKeys = 300000, kWorkers = 8, kSample = 65536;

void expect(bool ok, const char* what) {
  if (!ok) {
    std::fprintf(stderr, "failed %s\n", what);
    std::exit(1);
  }
}
void good(const rk::Status& s) {
  if (!s.ok()) {
    std::fprintf(stderr, "status %s\n", s.ToString().c_str());
    std::exit(1);
  }
}
uint64_t mix(uint64_t n) {
  n = (n ^ (n >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  n = (n ^ (n >> 27)) * UINT64_C(0x94d049bb133111eb);
  return n ^ (n >> 31);
}
using Key = std::array<uint64_t,4>;
using Value = std::array<uint64_t,10>;
template <class T> rk::Slice bytes(const T& obj) {
  return rk::Slice(reinterpret_cast<const char*>(obj.data()), sizeof(obj));
}
struct Read {
  uint32_t index;
  Key key;
  Value value;
  Read(uint64_t seed, uint32_t id) : index(id) {
    const uint64_t u = (seed << 32) + id;
    for (uint64_t i=0; i<key.size(); ++i)
      key[i] = mix(u + (i<<47));
    for (uint64_t i=0; i<value.size(); ++i)
      value[i] = mix(u + ((i+4)<<47));
  }
  void get(rk::DB* db, rk::ColumnFamilyHandle* cf, rk::PinnableSlice* v) const {
    v->Reset();
    const auto status = db->Get(rk::ReadOptions(),cf,bytes(key),v);
    if (index >= kKeys) expect(status.IsNotFound(),"absent");
    else {
      good(status);
      expect(*v==bytes(value),"value");
    }
  }
};
uint32_t draw(uint64_t seed, uint64_t q, unsigned miss) {
  const uint64_t x = mix((seed<<32) + q + (UINT64_C(1)<<56));
  return uint32_t(x) % kKeys + ((x >> 32) % 100 < miss ? kKeys : 0);
}
struct Trace {
  uint64_t hit=0, proven=0, wrong=0, absent=0, skipped=0, retry=0;
  uint64_t untrusted=0, attempts=0, expected=0, checksum=0;
};
void audit(rk::DB* db, rk::ColumnFamilyHandle* cf, const Proof& image,
           const rk::epoch::ReadHashProtocol& protocol,
           const std::vector<uint8_t>& owners, uint32_t seed, unsigned files,
           unsigned miss, bool resume) {
  route_resume_proven_owner=resume;
  Trace r;
  rk::PinnableSlice value;
  for (uint64_t i=0; i<kSample; ++i) {
    Read read(seed,draw(seed,i,miss));
    rk::epoch::PointReadTrace t;
    {
      rk::epoch::ScopedThreadPointReadTrace collect(&t);
      read.get(db,cf,&value);
    }
    expect(t.invoked && t.completed && t.entered_sst && !t.memtable_terminal &&
           t.source_lookup && t.direct_enabled && t.source_enabled &&
           t.canonical_upper_candidates==files && !t.bottom_attempts &&
           !t.tombstone_attempts, "read trace");
    uint32_t h=files;
    if (read.index < kKeys) {
      h=files-1-read.index/(kKeys/files);
      ++r.hit;
    }
    const uint32_t identity=protocol.Hash(bytes(read.key)).identity();
    const uint32_t j=owners[image.classes().spec().ClassOf(identity)];
    auto p=image.LookupIdentity(identity);
    expect(p.branch==t.source_branch && j<=h,"oracle order");
    unsigned needed = h==files ? files : h+1;
    if (p.branch==Proof::Branch::kCleanMiss) {
      expect(j==files,"absent class");
      ++r.absent;
      needed=0;
    } else if (p.branch==Proof::Branch::kProven) {
      ++r.proven;
      expect(j<files && j==p.canonical_position,"earliest owner");
      if (j==h) needed=1;
      else {
        ++r.wrong;
        if (j) ++r.retry;
        if (resume) {
          needed-=j;
          r.skipped+=j;
        }
      }
    } else {
      ++r.untrusted;
    }
    expect(needed==t.upper_attempts,"exact file count");
    r.attempts+=t.upper_attempts;
    r.expected+=needed;
    r.checksum=mix(r.checksum + read.index + 1);
  }
  std::printf("trace %u %u %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
              " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
              " %" PRIu64 "\n",miss,unsigned(resume),r.hit,r.proven,r.wrong,
              r.absent,r.untrusted,r.retry,r.skipped,r.attempts,r.expected,r.checksum);
}
void timed(rk::DB* db,rk::ColumnFamilyHandle* cf,uint32_t seed,unsigned miss,
           bool resume,uint32_t ops) {
  route_resume_proven_owner=resume;
  std::array<std::thread,kWorkers> pool;
  std::array<uint64_t,kWorkers> sums{},hits{};
  std::atomic<unsigned> ready{0},done{0};
  std::atomic<bool> go{false};
  for (unsigned j=0;j<kWorkers;++j) {
    pool[j]=std::thread([&,j] {
      rk::PinnableSlice value;
      uint64_t hash=0,h=0;
      ++ready;
      while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
      for (uint32_t q=j; q<ops; q+=kWorkers) {
        Read read(seed,draw(seed,q,miss));
        read.get(db,cf,&value);
        h+=read.index<kKeys;
        hash=mix(hash+read.index+1);
      }
      hits[j]=h;
      sums[j]=hash;
      ++done;
    });
  }
  while (ready!=kWorkers) std::this_thread::yield();
  auto begin=Clock::now();
  go.store(true,std::memory_order_release);
  while (done!=kWorkers) std::this_thread::yield();
  auto end=Clock::now();
  for(auto& t:pool) t.join();
  const auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count();
  uint64_t total=0,hash=0;
  for (unsigned j=0;j<kWorkers;++j) {
    total+=hits[j];
    hash=mix(hash+sums[j]);
  }
  std::printf("time %u %u %u %lld %" PRIu64 " %" PRIu64 "\n",
              miss,unsigned(resume),ops,static_cast<long long>(ns),total,hash);
}
}  // namespace

int main(int argc, char** argv) {
  if(argc!=7) return 2;
  std::setvbuf(stdout,nullptr,_IOLBF,0);
  const auto seed=uint32_t(std::stoul(argv[2]));
  const auto files=unsigned(std::stoul(argv[3]));
  const auto bits=unsigned(std::stoul(argv[4]));
  const auto order=unsigned(std::stoul(argv[5]));
  const auto ops=uint32_t(std::stoul(argv[6]));
  expect((files==3||files==8)&&(bits==18||bits==22)&&order<6,"geometry");
  expect((ops==262144||ops==4194304)&&kKeys%files==0,"counts");
  rk::Options o;
  o.create_if_missing=true;
  o.create_missing_column_families=true;
  o.error_if_exists=true;
  o.max_open_files=-1;
  o.allow_mmap_reads=true;
  o.compression=rk::kNoCompression;
  o.write_buffer_size=32U<<20;
  o.target_file_size_base=32U<<20;
  o.disable_auto_compactions=true;
  o.level0_file_num_compaction_trigger=o.level0_slowdown_writes_trigger=
      o.level0_stop_writes_trigger=1000000;
  rk::ColumnFamilyOptions native(o);
  o.epoch_slab_options.enable_epoch_system=true;
  o.epoch_slab_options.fanout=16;
  o.epoch_slab_options.non_bottom_stages=1;
  o.epoch_slab_options.target_file_size=32U<<20;
  rk::RouteReadTableOptions table;
  table.block_size=1024;
  table.hash_keys={31,47,59,71};
  table.source_class_bits=bits;
  o.table_factory.reset(rk::NewRouteReadTableFactory(table,4));
  rk::DB* raw=nullptr;
  std::vector<rk::ColumnFamilyHandle*> handles;
  good(rk::DB::Open(o,argv[1],{{rk::kDefaultColumnFamilyName,native},
         {"index",rk::ColumnFamilyOptions(o)}},&handles,&raw));
  std::unique_ptr<rk::DB> db(raw);
  auto* cf=handles.at(1);
  auto* e=static_cast<rk::DBImpl*>(raw)->epoch_engine();
  e->StopCompactionThread();
  for (uint32_t id=0;id<kKeys;++id) {
    Read r(seed,id);
    good(db->Put(rk::WriteOptions(),cf,bytes(r.key),bytes(r.value)));
    if((id+1)%(kKeys/files)==0) good(db->Flush(rk::FlushOptions(),cf));
  }
  {
    auto snapshot=e->current_snapshot();
    auto image=snapshot->route_state(0)->read_source;
    expect(image && image->canonical_sources()==files &&
           image->classes().spec().universe()==(UINT64_C(1)<<bits),"layout");
    rk::epoch::ReadHashProtocol protocol;
    protocol.cf_id=cf->GetID();
    protocol.normalization_id=table.normalization_id;
    protocol.SetKeys(table.hash_keys);
    std::vector<uint8_t> owners(1U<<bits,files);
    rk::PinnableSlice value;
    for(uint32_t id=0;id<kKeys;++id) {
      Read r(seed,id);
      const auto identity=protocol.Hash(bytes(r.key)).identity();
      owners[image->classes().spec().ClassOf(identity)]=files-1-id/(kKeys/files);
      r.get(raw,cf,&value);
    }
    std::printf("loaded %u %u %u %u %zu\n",seed,files,bits,order,image->ReferencedBytes());
    const std::array<unsigned,3> mixes={0,10,90};
    for (unsigned j=0;j<3;++j) {
      const auto m=mixes[(j+order)%3];
      bool first=(order+j)%2;
      for (bool r:{first,!first})
        audit(raw,cf,*image,protocol,owners,seed,files,m,r);
      for (bool r:{first,!first})
        timed(raw,cf,seed,m,r,ops);
      expect(e->current_snapshot()==snapshot,"frozen files");
    }
  }
  for(auto* h:handles) good(db->DestroyColumnFamilyHandle(h));
  good(db->Close());
  std::puts("verified");
}
