// Three ways to index the same revision chains, with independent point,
// concurrent-publication and sorted-iterator oracles.
#include <atomic>
#include <thread>
#include <unordered_map>
#include "base.cc"
#include "tagged.cc"
#include "linked.cc"
#include "inputs.inc"

constexpr size_t lookups = 262144;
using Key = std::array<char, 32>;
using Keys = vector<Key>;

const char* lookup(rk::MemTableRep& rep, rk::Slice user, uint64_t snap) {
  rk::LookupKey k(user, snap);
  const char* result = nullptr;
  rep.Get(k, &result, [](void* dest, const char* row) -> bool {
    *static_cast<const char**>(dest) = row;
    return false;
  });
  return result;
}

rk::Slice user_of(const char* row) {
  return rk::ExtractUserKey(rk::GetLengthPrefixedSlice(row));
}

void put(rk::MemTableRep& rep, const string& row) {
  char* p = nullptr;
  auto h = rep.Allocate(row.size(), &p);
  std::memcpy(p, row.data(), row.size());
  rep.Insert(h);
}

template<class Rep>
void collision_test(const Cmp& cmp) {
  // One bucket. The same tag can occur on different user keys. A value
  // and deletion can also tie on sequence within one user history.
  Rows keys = {"", "z", string(1,'\0'), string(111,'z'), string(192,'\0')};
  for (unsigned i=0; i<26; ++i) {
    keys.emplace_back(17,'0');
    rk::PutFixed32(&keys.back(),i);
  }
  Rows input;
  for (unsigned i=1; i<=192; ++i) {
    for (const auto& key : keys) {
      if (i%4 || i%12==0) input.push_back(encode(key, i, string(17,char(i))));
      if (!(i%4)) input.push_back(encode(key, i, "", rk::kTypeDeletion));
    }
  }
  std::mt19937_64 rnd(59017);
  std::shuffle(input.begin(), input.end(), rnd);
  // The memtable comparator treats two types at one sequence as equal.
  // Insert places a tie before every earlier insertion at that sequence.
  Rows oracle(input.rbegin(),input.rend());
  std::stable_sort(oracle.begin(),oracle.end(),[&](const string& a,const string& z) {
    return cmp(a.data(),z.data())<0;
  });
  rk::Arena arena;
  Rep target(cmp, &arena, 1);
  for (const auto& row : input) put(target, row);
  for (const auto& row : oracle) expect(target.Contains(row.data()));
  std::unique_ptr<rk::MemTableRep::Iterator> it(target.GetIterator());
  it->SeekToFirst();
  size_t ties=0;
  for (size_t i=0;i<oracle.size();++i,it->Next()) {
    expect(it->Valid());
    auto row=it->key();
    if (std::memcmp(oracle[i].data(),row,oracle[i].size())) {
      std::fprintf(stderr,"position=%zu compare=%d expected=%llu got=%llu\n",
           i,cmp(oracle[i].data(),row),
           (unsigned long long)rk::ExtractInternalKeyFooter(rk::GetLengthPrefixedSlice(oracle[i].data())),
           (unsigned long long)rk::ExtractInternalKeyFooter(rk::GetLengthPrefixedSlice(row)));
      expect(false);
    }
    if (i && cmp(oracle[i].data(),oracle[i-1].data())==0) ++ties;
  }
  expect(!it->Valid() && ties==16*keys.size());
  check_order(*it, oracle);
  keys.push_back("absent");
  size_t count = 0;
  for (uint64_t i=0; i<=193; ++i) {
    for (const auto& key : keys) {
      rk::LookupKey query(key, i);
      auto found = std::lower_bound(oracle.begin(), oracle.end(), query.internal_key(),
          [&](const string& a, rk::Slice k) {return cmp(a.data(), k)<0;});
      const auto* row = lookup(target, key, i);
      if (found == oracle.end() || user_of(found->data()) != rk::Slice(key)) {
        expect(!row);
      } else {
        expect(row && !std::memcmp(row,found->data(),found->size()));
      }
      ++count;
    }
  }
  std::fprintf(stderr,"collisions=%zu snapshots=%zu\n",input.size(),count);
}

template<class Rep>
void concurrent_test(const Cmp& cmp) {
  constexpr unsigned domain=128, n=65536, readers=4;
  rk::Arena arena;
  Rep target(cmp, &arena, 4);
  std::array<string, domain> keys;
  for (unsigned i=0; i<domain; ++i) {
    keys[i] = "shared/";
    rk::PutFixed32(&keys[i], i);
  }
  std::atomic<unsigned> committed{0}, ready{0}, live{0};
  vector<std::thread> threads;
  for (unsigned worker=0; worker<readers; ++worker) {
    threads.emplace_back([&,worker]() {
      std::mt19937_64 rng(1327 + worker);
      ready.fetch_add(1, std::memory_order_release);
      while (committed.load(std::memory_order_acquire) < domain)
        std::this_thread::yield();
      for (unsigned i=0; i<n; ++i) {
        const auto limit = committed.load(std::memory_order_acquire);
        const unsigned id = rng()%domain;
        const unsigned snap = limit - (rng() % std::min<unsigned>(limit-domain+1, 600));
        const unsigned version = snap - (snap-id-1)%domain;
        const auto* row = lookup(target, keys[id], snap);
        const auto oracle = encode(keys[id], version, string(32, char(version)));
        expect(row && !std::memcmp(row, oracle.data(), oracle.size()));
        if (i==0) live.fetch_add(1,std::memory_order_release);
      }
    });
  }
  while (ready.load(std::memory_order_acquire) != readers)
    std::this_thread::yield();
  for (unsigned i=1; i<=n; ++i) {
    put(target, encode(keys[(i-1)%domain],i,string(32,char(i))));
    committed.store(i, std::memory_order_release);
    if (i==domain) {
      while (live.load(std::memory_order_acquire) != readers)
        std::this_thread::yield();
    }
  }
  for (auto& t : threads) t.join();
  std::fprintf(stderr,"published=%u snapshots=%u\n",n,n*readers);
}

template<class Rep>
void verify_rep(const Cmp& cmp) {
  boundaries<Rep>(cmp);
  collision_test<Rep>(cmp);
  concurrent_test<Rep>(cmp);
}

Keys draw(const char* file, const Rows& inputs, unsigned seed, unsigned task) {
  Keys keys(lookups);
  if (!task) {
    std::mt19937_64 gen(seed);
    for (auto& dst : keys) {
      const auto k = user_of(inputs[gen()%inputs.size()].data());
      expect(k.size()==dst.size());
      std::memcpy(dst.data(), k.data(), dst.size());
    }
    return keys;
  }
  utils::Properties p;
  std::ifstream spec(file);
  expect(spec && p.Load(spec));
  p.SetProperty("recordcount","1000000");
  p.SetProperty("operationcount","8388608");
  p.SetProperty("fieldcount","1");
  p.SetProperty("fieldlength","80");
  p.SetProperty("keylength","32");
  p.SetProperty("insertorder","hashed");
  for (unsigned worker=0; worker<8; ++worker) {
    utils::Seed((seed+89175ULL)*65537+worker);
    ycsbc::CoreWorkload stream;
    stream.Init(p);
    for (size_t i=worker; i<keys.size();) {
      const auto op=stream.NextOperation();
      const auto k=stream.NextTransactionKey();
      if (op==ycsbc::UPDATE) {
        vector<ycsbc::DB::KVPair> values;
        if (stream.write_all_fields()) stream.BuildValues(values);
        else stream.BuildUpdate(values);
        continue;
      }
      expect(op==ycsbc::READ && k.size()==keys[i].size());
      std::memcpy(keys[i].data(),k.data(),k.size());
      if (task==2) std::memcpy(keys[i].data(),"common::",8);
      i+=8;
    }
  }
  return keys;
}

uint64_t probe(rk::MemTableRep& rep, const Keys& keys) {
  uint64_t sum=0;
  for (const auto& k : keys) {
    const auto* p=lookup(rep, rk::Slice(k.data(),k.size()), total);
    if (p) sum+=rk::GetInternalKeySeqno(rk::GetLengthPrefixedSlice(p));
  }
  return sum;
}

int main(int argc,char** argv) {
  expect(argc==4);
  Cmp cmp{rk::InternalKeyComparator(rk::BytewiseComparator())};
  const unsigned seed=std::stoul(argv[2]);
  const unsigned block=std::stoul(argv[3]);
  if (!seed) {
    verify_rep<rk::versioned_hash::Rep>(cmp);
    verify_rep<rk::tagged::Rep>(cmp);
    verify_rep<rk::linked::Rep>(cmp);
    return 0;
  }
  const auto traces=generate(argv[1],seed);
  const char* workload[]={"distinct","updates","prefix"};
  const char* names[]={"split","tagged","linked"};
  std::puts("seed,workload,cycle,position,arm,records,distinct,digest,hits,check,arena,insert_ns,lookup_ns,order_ns");
  for (unsigned t=0;t<3;++t) {
    const unsigned j=(t+block)%3;
    const auto& input=traces[j];
    const auto sorted=reference(cmp,input);
    const auto id=digest(sorted);
    const auto keys=draw(argv[1], input, seed, j);
    std::unordered_map<string,const string*> latest;
    for (const auto& r : input) latest[user_of(r.data()).ToString()]=&r;
    vector<const string*> oracle;
    size_t hits=0;
    uint64_t answer=0;
    for (const auto& k : keys) {
      auto m=latest.find(string(k.data(),k.size()));
      const auto* row=m==latest.end() ? nullptr : m->second;
      oracle.push_back(row);
      if (row) {
        ++hits;
        answer+=rk::GetInternalKeySeqno(rk::GetLengthPrefixedSlice(row->data()));
      }
    }
    for (unsigned rep=0;rep<3;++rep) {
      for (unsigned pos=0;pos<3;++pos) {
        const unsigned slot=(pos+rep+block)%3;
        const unsigned a=block%2 ? 2-slot : slot;
        rk::Arena arena;
        const auto start=ns();
        std::unique_ptr<rk::MemTableRep> table;
        if (!a) table=std::make_unique<rk::versioned_hash::Rep>(cmp,&arena,65536);
        if (a==1) table=std::make_unique<rk::tagged::Rep>(cmp,&arena,65536);
        if (a==2) table=std::make_unique<rk::linked::Rep>(cmp,&arena,65536);
        add(*table,input);
        const auto frozen=ns();
        const uint64_t result=probe(*table,keys);
        const auto stop=ns();
        std::unique_ptr<rk::MemTableRep::Iterator> it(table->GetIterator());
        uint64_t sum=0;
        for (it->SeekToFirst();it->Valid();it->Next())
          sum+=rk::GetInternalKeySeqno(rk::GetLengthPrefixedSlice(it->key()));
        const auto finish=ns();
        expect(result==answer && sum==total*(total+1)/2);
        check_order(*it,sorted);
        for (size_t i=0;i<keys.size();++i) {
          const auto* row=lookup(*table,rk::Slice(keys[i].data(),keys[i].size()),total);
          const auto* v=oracle[i];
          expect(v ? row && !std::memcmp(row,v->data(),v->size()) : !row);
        }
        std::printf("%u,%s,%u,%u,%s,%zu,%zu,%llu,%zu,%llu,%zu,%llu,%llu,%llu\n",
          seed,workload[j],rep,pos,names[a],input.size(),latest.size(),
          (unsigned long long)id,hits,(unsigned long long)result,arena.MemoryAllocatedBytes(),
          (unsigned long long)(frozen-start),(unsigned long long)(stop-frozen),
          (unsigned long long)(finish-stop));
      }
    }
    std::fflush(stdout);
  }
}
