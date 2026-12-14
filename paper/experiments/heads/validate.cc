// Exercise bytewise order, collisions and every historical lookup position.
#include "version_heads.h"
#include "util/coding.h"
#include <algorithm>
#include <cstdio>
#include <numeric>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
using namespace ROCKSDB_NAMESPACE;

void expect(bool ok) {
  if (!ok) throw std::runtime_error("unexpected version or ordering");
}
std::string Encode(const std::string& key, uint64_t seq) {
  std::string s;
  PutVarint32(&s, static_cast<uint32_t>(key.size()+8));
  s+=key;
  PutFixed64(&s, PackSequenceAndType(seq, seq%5 ? kTypeValue : kTypeDeletion));
  s.push_back(0); // encoded empty value
  return s;
}
void Add(version_heads::Rep* t, const std::string& s) {
  char* loc;
  auto handle=t->Allocate(s.size(),&loc);
  std::memcpy(loc,s.data(),s.size());
  t->Insert(handle);
}

int main() {
  MemTable::KeyComparator cmp{InternalKeyComparator(BytewiseComparator())};
  DBOptions db;
  db.allow_concurrent_memtable_write=false;
  ColumnFamilyOptions cf;
  auto valid=[&](size_t n){return version_heads::Factory(n).ValidateOptions(db,cf).ok();};
  expect(valid(1) && valid(8) && !valid(0) && !valid(12));
  cf.comparator=ReverseBytewiseComparator();
  expect(!valid(4));
  cf.comparator=BytewiseComparator();
  db.allow_concurrent_memtable_write=true;
  expect(!valid(4));
  db.allow_concurrent_memtable_write=false;
  db.unordered_write=true;
  expect(!valid(4));

  std::vector<std::string> keys={"",std::string(1,0),std::string(2,0),
      "a",std::string("a\0",2),std::string("a\0\0",3),std::string(1,char(255))};
  for (unsigned i=0;i<64;++i) {
    keys.push_back(std::string(8,'x')+char(i));
    keys.push_back(std::string(230,char(255))+char(i));
    keys.push_back(char(100+i)+std::string((i%16)+1,'A'));
  }
  std::sort(keys.begin(),keys.end());
  expect(std::adjacent_find(keys.begin(),keys.end())==keys.end());
  constexpr unsigned versions=29;
  std::vector<std::string> expected;
  for (const auto& k:keys)
    for (unsigned v=versions;v;--v) expected.push_back(Encode(k,v*2));
  std::vector<size_t> order(expected.size());
  std::iota(order.begin(),order.end(),0);
  std::mt19937 rng(717);
  size_t observed=0, seeks=0, callbacks=0;
  for (auto buckets : {1,8,32768}) {
    Arena arena;
    version_heads::Rep t(cmp,&arena,buckets);
    auto* cursor=t.GetIterator(&arena);
    cursor->SeekToLast(); expect(!cursor->Valid());
    cursor->SeekForPrev(GetLengthPrefixedSlice(expected[0].data()),nullptr);
    expect(!cursor->Valid());
    cursor->~Iterator();
    std::shuffle(order.begin(),order.end(),rng);
    for (size_t i:order) Add(&t,expected[i]);
    t.MarkReadOnly();
    std::unique_ptr<MemTableRep::Iterator> it(t.GetIterator());
    auto check=[&](size_t i) {
      expect(it->Valid()==(i<expected.size()));
      if (it->Valid()) {
        expect(std::memcmp(expected[i].data(),it->key(),expected[i].size())==0);
        ++observed;
      }
    };
    it->SeekToFirst();
    for (size_t i=0;i<expected.size();++i) { check(i); it->Next(); }
    expect(!it->Valid());
    it->SeekToLast();
    for (size_t i=expected.size();i>0;--i) { check(i-1); it->Prev(); }
    expect(!it->Valid());
    for (size_t k=0;k<keys.size();++k) {
      for (unsigned seq=0;seq<=2*versions+1;++seq) {
        std::string encoded=Encode(keys[k],seq);
        const Slice target=GetLengthPrefixedSlice(encoded.data());
        bool present=seq>0 && seq%2==0;
        expect(t.Contains(encoded.data())==present);
        auto first=std::lower_bound(expected.begin(),expected.end(),target,
            [&](const std::string& a,const Slice& b){return cmp(a.data(),b)<0;});
        size_t pos=static_cast<size_t>(first-expected.begin());
        it->Seek(target,encoded.data()); check(pos);
        it->SeekForPrev(target,nullptr); check(present ? pos : pos-1);
        seeks+=2;
        std::vector<uint64_t> seen;
        t.Get(LookupKey(keys[k],seq),&seen,[](void* arg,const char* entry) {
          auto* v=static_cast<std::vector<uint64_t>*>(arg);
          v->push_back(GetInternalKeySeqno(GetLengthPrefixedSlice(entry)));
          return true;
        });
        expect(seen.size()==seq/2);
        for (unsigned i=0;i<seen.size();++i) expect(seen[i]==2*(seq/2-i));
        callbacks+=seen.size();
      }
    }
  }
  // Publish a serial revision stream and concurrently ask for exact older
  // revisions. No slice is kept after its arena dies.
  Arena arena;
  version_heads::Rep t(cmp,&arena,1);
  std::atomic<unsigned> last{0},ready{0};
  std::vector<std::thread> tasks;
  for (unsigned id=0;id<4;++id) {
    tasks.emplace_back([&,id] {
      ready.fetch_add(1);
      while (!last.load(std::memory_order_acquire)) std::this_thread::yield();
      for (unsigned i=0;i<10000;++i) {
        unsigned seq=last.load(std::memory_order_acquire);
        seq-=std::min(seq-1,(i+id)%23);
        uint64_t seen=0;
        t.Get(LookupKey("x",seq),&seen,[](void* arg,const char* entry){
          *static_cast<uint64_t*>(arg)=GetInternalKeySeqno(GetLengthPrefixedSlice(entry));
          return false;
        });
        expect(seen==seq);
      }
    });
  }
  while (ready.load()<tasks.size()) std::this_thread::yield();
  for (unsigned seq=1;seq<=40000;++seq) {
    Add(&t,Encode("x",seq));
    last.store(seq,std::memory_order_release);
  }
  for (auto& task:tasks) task.join();
  std::printf("keys=%zu versions=%u widths=3 rows=%zu seeks=%zu callbacks=%zu concurrent=40000\n",
              keys.size(),versions,observed,seeks,callbacks);
}
