// Regression of the full-order HashLinkListRep iterator, outside benchmark timing.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>
#include "db/dbformat.h"
#include "db/memtable.h"
#include "memory/arena.h"
#include "rocksdb/comparator.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/slice_transform.h"
#include "util/coding.h"
#include "util/hash.h"

namespace rk = ROCKSDB_NAMESPACE;
namespace {
using Iterator = rk::MemTableRep::Iterator;
using std::string;
using std::vector;
using U = uint64_t;
struct Stats {
  U tables=0, entries=0, iterators=0, walks=0, seek=0, prev=0, comparisons=0;
  U active=0, frozen=0;
} stats;
// Count comparisons during reverse traversal, excluding iterator creation and
// SeekToLast(). The legacy skip list searches for the predecessor each time.
struct Counting : rk::MemTable::KeyComparator {
  using rk::MemTable::KeyComparator::KeyComparator;
  mutable U calls=0;
  int operator()(const char* a, const char* b) const override {
    ++calls;
    return rk::MemTable::KeyComparator::operator()(a,b);
  }
  int operator()(const char* a, const DecodedType& b) const override {
    ++calls;
    return rk::MemTable::KeyComparator::operator()(a,b);
  }
};
string context;
void check(bool ok, const string& error) {
  if (!ok) throw std::runtime_error(context + ": " + error);
}

// Order the reference from unencoded fields. All inserted (user, sequence)
// pairs are unique, even when a user has many versions.
struct Entry {
  string user;
  U sequence;
  rk::ValueType type;
  string internal;
  string encoded;
  const char* owned=nullptr;
  Entry(string key, U seq, rk::ValueType kind=rk::kTypeValue)
      : user(std::move(key)), sequence(seq), type(kind) {
    internal=rk::InternalKey(user,sequence,type).Encode().ToString();
    rk::PutLengthPrefixedSlice(&encoded,internal);
    string value;
    if (kind!=rk::kTypeDeletion) {
      value=string(4,'\0')+std::to_string(seq)+string(1,'\xff')+user;
    }
    rk::PutLengthPrefixedSlice(&encoded,value);
  }
};
struct Order {
  bool reversed;
  bool operator()(const Entry& a, const Entry& b) const {
    if (a.user!=b.user) return reversed ? a.user>b.user : a.user<b.user;
    // RocksDB's CompareKeySeq ignores the value type at equal sequence.
    return a.sequence>b.sequence;
  }
};

void expect(Iterator* it, const vector<Entry>& sorted, std::ptrdiff_t i) {
  ++stats.comparisons;
  const bool present=i>=0 && static_cast<size_t>(i)<sorted.size();
  check(it->Valid()==present,"unexpected position "+std::to_string(i));
  if (present) {
    const auto& record=sorted[i];
    const char* p=it->key();
    check(p==record.owned,"unexpected record address at "+std::to_string(i));
    check(rk::GetLengthPrefixedSlice(p)==rk::Slice(record.internal),"key at "+std::to_string(i));
    check(std::memcmp(p,record.encoded.data(),record.encoded.size())==0,
          "key/value bytes at "+std::to_string(i));
  }
}

struct Dispose {
  bool arena;
  void operator()(Iterator* it) const {
    if (arena) it->~Iterator();
    else delete it;
  }
};

void probe(rk::MemTableRep* rep, const vector<Entry>& sorted, Order cmp,
           rk::Arena* arena, const Counting& compare, bool frozen) {
  std::unique_ptr<Iterator,Dispose> it(rep->GetIterator(arena),Dispose{arena!=nullptr});
  ++stats.iterators;
  check(!it->Valid(),"new iterator must be invalid");
  const auto n=static_cast<std::ptrdiff_t>(sorted.size());
  it->SeekToFirst();
  for (std::ptrdiff_t i=0; i<n; ++i) {
    expect(it.get(),sorted,i);
    it->Next();
  }
  expect(it.get(),sorted,n);
  it->SeekToLast();
  const U before=compare.calls;
  for (std::ptrdiff_t i=n-1; i>=0; --i) {
    expect(it.get(),sorted,i);
    it->Prev();
  }
  expect(it.get(),sorted,-1);
  (frozen?stats.frozen:stats.active)+=compare.calls-before;
  stats.walks+=2;
  auto target=[&](const Entry& k) {
    // Use a linear oracle, independent of the candidate's binary searches.
    std::ptrdiff_t lower=0;
    while (lower<n && cmp(sorted[lower],k)) ++lower;
    auto upper=lower;
    while (upper<n && !cmp(k,sorted[upper])) ++upper;
    for (int mode=0; mode<3; ++mode) {
      const rk::Slice internal=mode==2?rk::Slice():rk::Slice(k.internal);
      const char* encoded=mode==0?nullptr:k.encoded.data();
      it->Seek(internal,encoded);
      ++stats.seek;
      expect(it.get(),sorted,lower);
      if (lower<n) {
        it->Next();
        expect(it.get(),sorted,lower+1);
        if (lower+1<n) {
          it->Prev();
          expect(it.get(),sorted,lower);
        }
      }
      it->SeekForPrev(internal,encoded);
      ++stats.prev;
      expect(it.get(),sorted,upper-1);
      if (upper>0) {
        it->Prev();
        expect(it.get(),sorted,upper-2);
        if (upper>1) {
          it->Next();
          expect(it.get(),sorted,upper-1);
        }
      }
    }
  };
  target(Entry("",rk::kMaxSequenceNumber));
  target(Entry(string(512,'\xff'),0));
  target(Entry("absent",13));
  for (const auto& item:sorted) {
    target(item);
    target(Entry(item.user,item.sequence-1));
    target(Entry(item.user,item.sequence,rk::kTypeDeletion));
  }
  // Fresh lookups after walking off either boundary.
  it->SeekToFirst();
  expect(it.get(),sorted,0);
  if (n) {
    it->Prev();
    expect(it.get(),sorted,-1);
  }
  it->SeekToLast();
  expect(it.get(),sorted,n-1);
}

void fixture(const string& name, size_t buckets, const vector<Entry>& entries, bool reverse) {
  context=name+(reverse?" reverse":" forward");
  rk::Arena data;
  Counting compare{rk::InternalKeyComparator(
      reverse ? rk::ReverseBytewiseComparator() : rk::BytewiseComparator())};
  std::unique_ptr<const rk::SliceTransform> transform(rk::NewNoopTransform());
  std::unique_ptr<rk::MemTableRepFactory> factory(
      rk::NewHashLinkListRepFactory(buckets,0,4096,false,32));
  std::unique_ptr<rk::MemTableRep> rep(
      factory->CreateMemTableRep(compare,&data,transform.get(),nullptr));
  auto input=entries;
  std::mt19937 rng(732527);
  std::shuffle(input.begin(),input.end(),rng);
  for (auto& item:input) {
    char* buffer=nullptr;
    auto handle=rep->Allocate(item.encoded.size(),&buffer);
    std::memcpy(buffer,item.encoded.data(),item.encoded.size());
    item.owned=buffer;
    check(rep->InsertKey(handle),"insert");
  }
  ++stats.tables;
  stats.entries+=input.size();
  Order cmp{reverse};
  std::sort(input.begin(),input.end(),cmp);
  for (size_t i=1;i<input.size();++i)
    check(cmp(input[i-1],input[i]),"duplicate internal key in fixture");
  std::unique_ptr<Iterator> active;
  for (bool frozen:{false,true}) {
    if (frozen) rep->MarkReadOnly();
    context=name+(reverse?" reverse":" forward")+(frozen?" immutable":" mutable");
    rk::Arena cursors;
    // Two iterators on one table hold independent positions. Destroy the
    // arena-owned object explicitly before releasing its storage.
    std::unique_ptr<Iterator> held(rep->GetIterator());
    ++stats.iterators;
    held->SeekToLast();
    probe(rep.get(),input,cmp,nullptr,compare,frozen);
    probe(rep.get(),input,cmp,&cursors,compare,frozen);
    expect(held.get(),input,static_cast<std::ptrdiff_t>(input.size())-1);
    if (!frozen) active=std::move(held);
    else {
      // A previously opened mutable iterator must remain usable while the
      // table is frozen and new iterators have been created and destroyed.
      check(active->Valid()==!input.empty(),"mutable position across freeze");
      if (!input.empty())
        check(active->key()==input.back().owned,"mutable key across freeze");
      active->SeekToFirst();
      check(active->Valid()==!input.empty(),"mutable first across freeze");
      if (!input.empty())
        check(active->key()==input.front().owned,"mutable seek across freeze");
    }
  }
  rep->MarkFlushed();
}

vector<Entry> mixed_buckets() {
  const size_t sizes[]={0,1,2,12,31,32,33,66};
  size_t counts[8]{};
  vector<Entry> out;
  for (unsigned i=0;out.size()<177 && i<100000;++i) {
    string key="bucket-"+std::to_string(i);
    size_t b=rk::GetSliceRangedNPHash(key,8);
    if (counts[b]>=sizes[b]) continue;
    ++counts[b];
    out.emplace_back(key,2*i+2,(i%7)==0?rk::kTypeDeletion:rk::kTypeValue);
  }
  for (size_t b=0;b<8;++b) check(counts[b]==sizes[b],"bucket population");
  return out;
}
} // namespace

int main() try {
  vector<Entry> versions, sparse;
  for (unsigned i=0; i<97; ++i)
    versions.emplace_back(string("x\0hot",5),2*i+2,i%8?rk::kTypeValue:rk::kTypeDeletion);
  for (unsigned i=0; i<1400; ++i) {
    string user(32,0);
    U x=UINT64_C(11400714819323198485)*(i+1);
    std::memcpy(user.data(),&x,8);
    sparse.emplace_back(user,2*i+2,i%19?rk::kTypeValue:rk::kTypeDeletion);
  }
  sparse.insert(sparse.end(),versions.begin(),versions.end());
  for (bool rev:{false,true}) {
    fixture("empty",8,{},rev);
    fixture("singleton",8,{Entry("q",3)},rev);
    fixture("binary",4,{Entry("",5),Entry(string(1,'\0'),2),Entry("a",4),
            Entry(string("a\0",2),6),Entry("aa",8),Entry(string(1,'\xff'),8),
            Entry(string(122,'x'),9),Entry(string(260,'x'),11)},rev);
    fixture("mixed",8,mixed_buckets(),rev);
    fixture("versions",1,versions,rev);
    fixture("sparse",32768,sparse,rev);
  }
  std::cerr<<"PREV active="<<stats.active<<" frozen="<<stats.frozen<<std::endl;
  std::cout<<"PASS tables="<<stats.tables<<" entries="<<stats.entries
           <<" iterators="<<stats.iterators<<" walks="<<stats.walks
           <<" seeks="<<stats.seek<<" prev_seeks="<<stats.prev
           <<" checks="<<stats.comparisons<<std::endl;
  return 0;
} catch(const std::exception& e) {
  std::cerr<<e.what()<<std::endl;
  return 1;
}
