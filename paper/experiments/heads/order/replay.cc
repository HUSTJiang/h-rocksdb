// Reconstruct ordered streams over identical, byte-checked MemTableRep input.
// The workload generator is the single-field client used for YCSB B.
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <time.h>
#include <vector>
#include "version_heads.h"
#include "partition_heads.h"
#include "rocksdb/slice_transform.h"
#include "util/coding.h"
#include "core/core_workload.h"

namespace rk = ROCKSDB_NAMESPACE;
using std::string;
using std::vector;
using Rows = vector<string>;
using Cmp = rk::MemTable::KeyComparator;

void expect(bool ok) {
  if (!ok) throw std::logic_error("replay mismatch");
}

uint64_t ns() {
  timespec t{};
  expect(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) == 0);
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

string encode(const string& key, uint64_t sequence, const string& value,
              rk::ValueType type = rk::kTypeValue) {
  string str;
  rk::PutVarint32(&str, uint32_t(key.size()+8));
  str.append(key);
  rk::PutFixed64(&str, rk::PackSequenceAndType(sequence, type));
  rk::PutVarint32(&str, uint32_t(value.size()));
  str.append(value);
  return str;
}

constexpr size_t total = 49152;
using Traces = std::array<Rows, 3>;

Traces generate(const char* path, unsigned seed) {
  utils::Properties p;
  std::ifstream spec(path);
  expect(spec && p.Load(spec) && p.GetProperty("requestdistribution") == "zipfian");
  p.SetProperty("recordcount", "1000000");
  p.SetProperty("operationcount", "8388608");
  p.SetProperty("fieldcount", "1");
  p.SetProperty("fieldlength", "80");
  p.SetProperty("keylength", "32");
  p.SetProperty("insertorder", "hashed");
  Traces traces;
  for (auto& t : traces) t.resize(total);
  for (unsigned thread=0;thread<8;++thread) {
    utils::Seed(seed * 65537ULL + thread);
    ycsbc::CoreWorkload w;
    w.Init(p);
    expect(w.read_all_fields());
    for (size_t pos=thread;pos<total;) {
      const auto op = w.NextOperation();
      const string key = w.NextTransactionKey();
      if (op == ycsbc::READ) continue;
      expect(op == ycsbc::UPDATE);
      vector<ycsbc::DB::KVPair> values;
      if (w.write_all_fields()) {
        w.BuildValues(values);
      } else {
        w.BuildUpdate(values);
      }
      expect(values.size()==1 && key.size()==32 && values[0].second.size()==80);
      string prefix = key;
      prefix.replace(0,8,"common::");
      traces[1][pos] = encode(key,pos+1,values[0].second);
      traces[2][pos] = encode(prefix,pos+1,values[0].second);
      pos+=8;
    }
  }
  // A load-only stream uses 49,152 unique IDs in a seed-dependent permutation.
  std::mt19937_64 rng(seed);
  ycsbc::CoreWorkload load;
  load.Init(p);
  Rows keys;
  for (size_t i=0;i<total;++i) keys.emplace_back(load.NextSequenceKey());
  std::shuffle(keys.begin(),keys.end(),rng);
  for (size_t i=0;i<total;++i)
    traces[0][i]=encode(keys[i],i+1,string(80,char(i)));
  return traces;
}

uint64_t digest(const Rows& rows) {
  uint64_t id=14695981039346656037ULL;
  for (const auto& s:rows)
    for (unsigned char c:s) id=(id^c)*1099511628211ULL;
  return id;
}

void check_order(rk::MemTableRep::Iterator& it, const Rows& expected) {
  it.SeekToFirst();
  for (auto& row : expected) {
    expect(it.Valid() && std::memcmp(row.data(), it.key(), row.size())==0);
    it.Next();
  }
  expect(!it.Valid());
  it.SeekToLast();
  for (auto i=expected.size();i>0;--i) {
    const auto& row=expected[i-1];
    expect(it.Valid() && std::memcmp(row.data(), it.key(), row.size())==0);
    it.Prev();
  }
  expect(!it.Valid());
}

void add(rk::MemTableRep& target, const Rows& rows) {
  for (const auto& r:rows) {
    char* p=nullptr;
    auto h=target.Allocate(r.size(), &p);
    std::memcpy(p,r.data(),r.size());
    target.Insert(h);
  }
  target.MarkReadOnly();
}

Rows reference(const Cmp& cmp, const Rows& rows) {
  Rows sorted(rows);
  std::sort(sorted.begin(),sorted.end(),[&](const string& a,const string& b) {
    return cmp(a.data(),b.data())<0;
  });
  return sorted;
}

// Force the partitioned branch, short keys, equal words, binary zero padding,
// long keys and ties in the second word. Exercise both seek directions.
void boundaries(const Cmp& cmp) {
  size_t checked=0, seeks=0;
  for (int variation : {0,1,2,3,4}) {
    std::mt19937_64 rng(3949+variation);
    Rows input;
    for (unsigned i=0;i<32768;++i) {
      string key(8,'\0');
      if (variation==0) key.clear();
      if (variation==2) key.append(8,'z');
      if (variation==3) key.assign(1,char(i%2));
      if (variation==4) key.append(150,'q');
      if (i%97) {
        rk::PutFixed64(&key,(i%7 ? i : 19));
      } else {
        key.resize(i%9);
      }
      input.emplace_back(encode(key,i+1,i%4 ? "yes" : "",
                                i%4 ? rk::kTypeValue : rk::kTypeDeletion));
    }
    std::shuffle(input.begin(),input.end(),rng);
    const Rows sorted=reference(cmp,input);
    rk::Arena arena;
    rk::partition_heads::Rep target(cmp,&arena,8192);
    add(target,input);
    std::unique_ptr<rk::MemTableRep::Iterator> it(target.GetIterator());
    check_order(*it,sorted);
    checked+=sorted.size();
    for (const auto& r:sorted) {
      const auto key=rk::GetLengthPrefixedSlice(r.data());
      it->Seek(key,r.data());
      expect(it->Valid() && !std::memcmp(r.data(),it->key(),r.size()));
      it->SeekForPrev(key,r.data());
      expect(it->Valid() && !std::memcmp(r.data(),it->key(),r.size()));
      seeks+=2;
    }
  }
  std::fprintf(stderr,"rows=%zu seeks=%zu\n",checked,seeks);
}

int main(int argc,char**argv) {
  expect(argc==3);
  Cmp cmp{rk::InternalKeyComparator(rk::BytewiseComparator())};
  const unsigned seed=std::stoul(argv[2]);
  if (!seed) {boundaries(cmp);return 0;}
  const auto traces=generate(argv[1],seed);
  const std::unique_ptr<const rk::SliceTransform> noop(rk::NewNoopTransform());
  std::unique_ptr<rk::MemTableRepFactory> hash(
      rk::NewHashLinkListRepFactory(65536,0,4096,false,32));
  const char* workloads[]={"distinct","updates","prefix"};
  const char* reps[]={"hash","heads","split"};
  std::puts("seed,workload,round,position,arm,records,distinct,digest,arena,insert_ns,build_ns,walk_ns,destroy_ns,check");
  for (unsigned s=0;s<traces.size();++s) {
    unsigned t=(s+seed)%3;
    const auto& rows=traces[t];
    const auto sorted=reference(cmp,rows);
    const auto sig=digest(sorted);
    size_t distinct=0;
    rk::Slice last;
    for (const auto& row:sorted) {
      auto user=rk::ExtractUserKey(rk::GetLengthPrefixedSlice(row.data()));
      distinct+=last!=user;
      last=user;
    }
    for (unsigned cycle=0;cycle<3;++cycle) {
      for (unsigned pos=0;pos<3;++pos) {
        const unsigned j=(pos+cycle+seed)%3;
        const unsigned arm=seed%2 ? j : 2-j;
        rk::Arena arena;
        const auto before=ns();
        std::unique_ptr<rk::MemTableRep> table;
        if (!arm) {
          table.reset(hash->CreateMemTableRep(cmp,&arena,noop.get(),nullptr));
        } else if (arm==1) {
          table=std::make_unique<rk::version_heads::Rep>(cmp,&arena,65536);
        } else {
          table=std::make_unique<rk::partition_heads::Rep>(cmp,&arena,65536);
        }
        add(*table,rows);
        const auto frozen=ns();
        std::unique_ptr<rk::MemTableRep::Iterator> it(table->GetIterator());
        const auto created=ns();
        size_t n=0;
        uint64_t sum=0;
        for (it->SeekToFirst();it->Valid();it->Next()) {
          sum+=rk::GetInternalKeySeqno(rk::GetLengthPrefixedSlice(it->key()));
          ++n;
        }
        const auto consumed=ns();
        expect(n==rows.size() && sum==n*(n+1)/2);
        check_order(*it,sorted);
        const auto before_free=ns();
        it.reset();
        const auto after=ns();
        std::printf("%u,%s,%u,%u,%s,%zu,%zu,%llu,%zu,%llu,%llu,%llu,%llu,%llu\n",
            seed,workloads[t],cycle,pos,reps[arm],n,distinct,
            (unsigned long long)sig,arena.MemoryAllocatedBytes(),
            (unsigned long long)(frozen-before),(unsigned long long)(created-frozen),
            (unsigned long long)(consumed-created),(unsigned long long)(after-before_free),
            (unsigned long long)sum);
      }
    }
    std::fflush(stdout);
  }
}
