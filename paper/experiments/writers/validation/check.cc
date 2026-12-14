// Compile the exact generated writer adapter into this non-timed regression.
#include "adapter.cc"
#include <cstdint>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>

namespace {
using Rows = std::map<std::string, std::string>;
using U = uint64_t;
constexpr unsigned population = 512, probes = 520;
struct Counts {
  U puts=0, deletes=0, snapshots=0, checks=0, old_checks=0, scans=0, records=0;
  U drains=0, opens=0;
} counts;
void require(bool ok, const std::string& what) {
  if (!ok) throw std::runtime_error(what);
}
const unsigned char* bytes(const std::string& x) {
  return reinterpret_cast<const unsigned char*>(x.data());
}
std::string key(unsigned id) {
  std::string s(32, 0);
  U a = (id + 1) * UINT64_C(11400714819323198485), b = id;
  std::memcpy(s.data(), &a, 8);
  std::memcpy(s.data()+8, &b, 8);
  return s;
}
std::string value(unsigned id, unsigned round) {
  std::string v(80,0);
  for (unsigned j=0; j<v.size(); ++j)
    v[j] = static_cast<char>(j * 37 + 7 * id + 19 * round);
  return v;
}
struct Trial {
  std::string path;
  Rows latest;
  std::unique_ptr<Store> store;
  std::unique_ptr<Worker> worker;
  void open(bool create) {
    worker.reset();
    store.reset();
    store.reset(static_cast<Store*>(e2_open(path.c_str(), create)));
    require(bool(store), "open");
    worker.reset(static_cast<Worker*>(e2_thread(store.get())));
    require(!worker->write.disableWAL && !worker->write.sync && worker->read.verify_checksums,
            "unexpected read/write settings");
    ++counts.opens;
  }
  void put(unsigned id, unsigned rev) {
    auto k=key(id), v=value(id,rev);
    require(e2_put(worker.get(),bytes(k),bytes(v))==1, "put");
    latest[k]=v;
    ++counts.puts;
  }
  void erase(unsigned id) {
    auto k=key(id);
    const auto status=store->db->Delete(worker->write,store->index(),k);
    require(status.ok(),"delete "+status.ToString());
    latest.erase(k);
    ++counts.deletes;
  }
  const rk::Snapshot* capture() {
    const auto* p=store->db->GetSnapshot();
    require(p!=nullptr,"snapshot");
    ++counts.snapshots;
    return p;
  }
  void point(unsigned id, const Rows& expected, const rk::Snapshot* snap) {
    auto k=key(id);
    auto it=expected.find(k);
    bool hit=it!=expected.end();
    worker->read.snapshot=snap;
    unsigned char raw[80];
    int result=e2_get(worker.get(),bytes(k),raw);
    worker->read.snapshot=nullptr;
    require(result==int(hit) && (!hit || !std::memcmp(raw,it->second.data(),80)),
            std::string(snap?"snapshot":"latest")+" Get at key "+std::to_string(id));
    ++counts.checks;
    counts.old_checks+=snap!=nullptr;
  }
  void check(const Rows& expected, const rk::Snapshot* snap=nullptr) {
    for (unsigned id=0; id<probes; ++id) point(id,expected,snap);
    rk::ReadOptions ro;
    ro.snapshot=snap;
    ro.total_order_seek=true;
    std::unique_ptr<rk::Iterator> iter(store->db->NewIterator(ro,store->index()));
    iter->SeekToFirst();
    for (const auto& kv:expected) {
      require(iter->Valid() && iter->key()==rk::Slice(kv.first) &&
              iter->value()==rk::Slice(kv.second),
              std::string(snap?"snapshot":"latest")+" ordered row "+std::to_string(counts.records));
      iter->Next();
      ++counts.records;
    }
    require(!iter->Valid() && iter->status().ok(), "unexpected row or iterator error");
    ++counts.scans;
  }
  void flush() {
    require(e2_drain(store.get())==1,"flush and drain");
    ++counts.drains;
  }
  void run() {
    open(true);
    for (unsigned i=0; i<population; ++i) put(i,0);
    const auto* s0=capture();
    const Rows r0=latest;
    for (unsigned r=1; r<=64; ++r) {
      put(7,r);
      point(7,latest,nullptr);
      point(7,r0,s0);
    }
    for (unsigned i=0; i<population; i+=3) erase(i);
    erase(7);
    erase(515);  // A never-inserted key.
    const auto* s1=capture();
    const Rows r1=latest;
    require(s0->GetSequenceNumber()<s1->GetSequenceNumber(),"snapshot sequence");
    auto verify=[&] {
      check(latest);
      check(r0,s0);
      check(r1,s1);
    };
    verify();
    flush();
    verify();
    for (unsigned round=0; round<4; ++round) {
      for (unsigned i=0; i<population; ++i) {
        if ((i+round)%5==0) erase(i);
        else put(i,65+round);
      }
      put(7,80+round);
      verify();
      flush();
      verify();
    }
    store->db->ReleaseSnapshot(s1);
    store->db->ReleaseSnapshot(s0);
    open(false);
    check(latest);
    for (unsigned i=0; i<population; i+=4) put(i,90);
    erase(7);
    check(latest);
    open(false);  // No explicit flush between this batch and clean close.
    check(latest);
    put(7,91);
    flush();
    open(false);
    check(latest);
  }
};
}  // namespace
int main(int argc,char** argv) try {
  require(argc==2,"expected a new database path");
  {
    Trial test;
    test.path=argv[1];
    test.run();
  }
  const auto& c=counts;
  std::cout<<"PASS puts="<<c.puts<<" deletes="<<c.deletes<<" snapshots="<<c.snapshots
           <<" gets="<<c.checks<<" snapshot_gets="<<c.old_checks<<" scans="<<c.scans
           <<" rows="<<c.records<<" drains="<<c.drains<<" opens="<<c.opens<<std::endl;
  return 0;
} catch(const std::exception& e) {
  std::cerr<<e.what()<<std::endl;
  return 1;
}
