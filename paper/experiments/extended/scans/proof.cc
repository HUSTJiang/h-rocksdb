#include "adapter.cc"
#include "db/version_set.h"
#include <algorithm>
#include <array>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

// Include exactly the planner compiled into the treatment. Compare its
// output to the full Version, including equal endpoints.
namespace ROCKSDB_NAMESPACE {
#include "groups.inc"
}

using Model = std::map<std::string,std::string>;

static uint64_t nkeys=0, seeks=0, passes=0;
static void expect(bool b,const char* why) {
  if (!b) {
    std::fprintf(stderr,"failed %s keys=%lu seeks=%lu passes=%lu\n",why,nkeys,seeks,passes);
    std::exit(4);
  }
}
static std::string key(unsigned i) {
  std::string k(32,'x');
  for (unsigned j=0;j<4;++j) k[j]=static_cast<char>((i>>(24-8*j))&255);
  return k;
}

static void synthetic() {
  std::mt19937 gen(42117);
  unsigned successful=0;
  for (unsigned t=0;t<256;++t) {
    std::array<rk::FileMetaData,48> fs;
    std::vector<rk::FileMetaData*> input;
    std::vector<std::vector<rk::FileMetaData*>> runs;
    std::vector<unsigned> start,end;
    for (auto& f:fs) {
      unsigned a=gen()%100, b=a+gen()%9;
      f.smallest=rk::InternalKey(key(a),12,rk::kTypeValue);
      f.largest=rk::InternalKey(key(b),10,rk::kTypeValue);
      start.push_back(a); end.push_back(b);
      input.push_back(&f);
    }
    if (!rk::GroupEpochScanFiles(input,&runs)) continue;
    ++successful;
    std::vector<int> owner(fs.size(),-1);
    for (size_t j=0;j<runs.size();++j) {
      int last=-1;
      for (auto* f:runs[j]) {
        size_t i=f-&fs[0];
        expect(owner[i]<0 && last<static_cast<int>(start[i]),"not disjoint");
        owner[i]=static_cast<int>(j);
        last=end[i];
      }
    }
    for (unsigned i=0;i<owner.size();++i) {
      expect(owner[i]>=0,"omitted input");
      for (unsigned j=0;j<i;++j) {
        if (end[i]>=start[j] && end[j]>=start[i])
          expect(owner[j]<owner[i],"overlap precedence");
      }
    }
  }
  expect(successful>=245,"synthetic coverage");
  std::printf("plans=%u\n",successful);
}

static void compare(rk::Iterator& it,Model::const_iterator pos,const Model& m) {
  expect(checked(it.status()),"iterator status");
  expect(it.Valid()==(pos!=m.end()),"validity");
  if (it.Valid()) {
    expect(it.key()==rk::Slice(pos->first) && it.value()==rk::Slice(pos->second),"row");
    ++nkeys;
  }
}

static void walk(Store* store,const Model& model,const rk::ReadOptions& ro) {
  ++passes;
  std::unique_ptr<rk::Iterator> it(store->db->NewIterator(ro,store->index()));
  it->SeekToFirst();
  for (auto p=model.begin();p!=model.end();++p) {
    compare(*it,p,model);
    it->Next();
  }
  compare(*it,model.end(),model);
  it->SeekToLast();
  for (auto p=model.end();p!=model.begin();) {
    compare(*it,--p,model);
    it->Prev();
  }
  compare(*it,model.end(),model);
  std::mt19937 gen(8245);
  for (int j=0;j<2500;++j) {
    auto probe=key(j<2 ? (j==0?0:UINT32_MAX) : gen());
    if (j%5==0) probe.resize(2);
    auto next=model.lower_bound(probe);
    it->Seek(probe); ++seeks;
    compare(*it,next,model);
    if (next!=model.end() && next!=model.begin()) {
      it->Prev(); compare(*it,std::prev(next),model);
      it->Next(); compare(*it,next,model);
    }
    auto prev=model.upper_bound(probe);
    it->SeekForPrev(probe); ++seeks;
    if (prev==model.begin()) prev=model.end();
    else --prev;
    compare(*it,prev,model);
    if (prev!=model.end() && std::next(prev)!=model.end()) {
      it->Next(); compare(*it,std::next(prev),model);
      it->Prev(); compare(*it,prev,model);
    }
  }
}

int main(int argc,char** argv) {
  if (argc!=2) return 1;
  synthetic();
  auto* store=static_cast<Store*>(e2_open(argv[1],1));
  expect(store,"open");
  auto* db=store->db;
  auto* cf=store->index();
  Model live;
  auto put=[&](unsigned i,unsigned n) {
    auto k=key(i);
    std::string value(80,static_cast<char>(n));
    expect(checked(db->Put({},cf,k,value)),"put");
    live[k]=value;
  };
  auto erase=[&](unsigned i) {
    auto k=key(i);
    expect(checked(db->Delete({},cf,k)),"delete");
    live.erase(k);
  };
  // Overlapping flushes; include boundaries and force scatter across routes.
  for (unsigned i=0;i<20;++i) {
    for (unsigned j=0;j<4096;++j)
      put((j*20+i)*UINT32_C(2654435761),i);
    if (i%4==0) for (unsigned j=0;j<16;++j) put(j<<28,i);
    expect(e2_drain(store)==1,"flush");
  }
  auto* impl=static_cast<rk::DBImpl*>(db);
  auto* cfd=impl->epoch_engine()->column_family();
  auto* sv=impl->GetAndRefSuperVersion(cfd);
  auto* info=sv->current->storage_info();
  std::vector<rk::FileMetaData*> files;
  std::vector<std::vector<rk::FileMetaData*>> groups;
  for (int level=0; level<info->num_levels(); ++level)
    for (auto* f:info->LevelFiles(level)) files.push_back(f);
  expect(rk::GroupEpochScanFiles(files,&groups) && groups.size()<files.size(),"grouping");
  std::printf("files=%zu runs=%zu\n",files.size(),groups.size());
  impl->ReturnAndCleanupSuperVersion(cfd,sv);
  auto saved=live;
  rk::ReadOptions before;
  before.snapshot=db->GetSnapshot();
  expect(before.snapshot,"snapshot");
  walk(store,saved,before);
  for (unsigned i=0;i<600;++i) {
    if (i%3==0) erase(i*UINT32_C(2654435761)); else put(i*UINT32_C(2654435761),67);
  }
  auto no_ranges=live;
  auto a=key(4U<<28), b=key(10U<<28);
  expect(checked(db->DeleteRange({},cf,a,b)),"range deletion");
  live.erase(live.lower_bound(a),live.lower_bound(b));
  put(6U<<28,79);
  no_ranges[key(6U<<28)]=std::string(80,79);
  rk::ReadOptions ignore;
  ignore.ignore_range_deletions=true;
  walk(store,live,{});
  walk(store,saved,before);
  walk(store,no_ranges,ignore);
  expect(e2_drain(store)==1,"mixed flush");
  walk(store,saved,before);
  walk(store,live,{});
  db->ReleaseSnapshot(before.snapshot);
  e2_close(store);
  store=static_cast<Store*>(e2_open(argv[1],0));
  expect(store,"reopen");
  walk(store,live,{});
  e2_close(store);
  std::printf("passes=%lu seeks=%lu rows=%lu\n",passes,seeks,nkeys);
}
