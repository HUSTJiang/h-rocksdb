// Non-timed semantic test against the exact benchmark adapter plus native CFs.
#include "adapter.cc"
#include <array>
#include <iostream>
#include <map>
#include <stdexcept>

namespace {
using std::string;
using U = uint64_t;
using Rows = std::map<int, string>;
using Values = std::array<Rows,2>;
using Iter = std::unique_ptr<rk::Iterator>;

void require(bool ok, const string& why) {
  if (!ok) throw std::runtime_error(why);
}
void check(const rk::Status& s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}

// Fixed-width binary strings in numeric order, with 0x00 and 0xff bytes.
// Key 256 sorts strictly beyond our entire data set.
string key(int i) {
  if (i == 256) return string(32, char(255));
  string s(32, 0);
  s[0] = static_cast<char>(i);
  s[3] = char(255);
  s[23] = static_cast<char>(255 - i);
  return s;
}

struct Model {
  const rk::Snapshot* snapshot;
  Values rows;
};

struct Counts {
  U opens=0, puts=0, deletes=0, ranges=0, snapshots=0, flushes=0, epoch_flushes=0;
  U range_only=0, checks=0, old_checks=0, scans=0, rows=0, seeks=0, pinned=0;
  U frozen=0, batches=0, batch_keys=0, get_errors=0, batch_errors=0;
  U digest=1469598103934665603ULL;
  void mix(U n) { digest = (digest ^ n) * 1099511628211ULL; }
  void report() {
    std::cout << "opens=" << opens << " puts=" << puts << " deletes=" << deletes
              << " ranges=" << ranges << " snapshots=" << snapshots
              << " flushes=" << flushes << " epoch_flushes=" << epoch_flushes
              << " range_only=" << range_only << " gets=" << checks << " old_gets=" << old_checks
              << " scans=" << scans << " rows=" << rows << " seeks=" << seeks
              << " pinned=" << pinned << " frozen=" << frozen << " batches=" << batches
              << " batch_keys=" << batch_keys << " get_errors=" << get_errors
              << " batch_errors=" << batch_errors << " digest=" << digest << "\n";
  }
};

class Fixture {
  std::unique_ptr<Store> s;
  string mode, path, phase;
  Values expected;
  std::vector<Model> history;
  Counts count;
  rk::WriteOptions write;

  rk::ColumnFamilyHandle* cf(int j) const { return s->handles.at(j); }
  int columns() const { return mode=="default" ? 1 : 2; }
  string context(int j, int id) const {
    return mode + " " + phase + " " + cf(j)->GetName() + " key=" + std::to_string(id);
  }

  void open(bool create) {
    require(!s && history.empty(),"open lifetime");
    if (mode=="mixed") {
      s.reset(static_cast<Store*>(e2_open(path.c_str(), create)));
      require(bool(s), "adapter open");
    } else {
      s=std::make_unique<Store>();
      rk::Options o;
      o.create_if_missing=create;
      o.create_missing_column_families=create;
      o.error_if_exists=create;
      o.epoch_slab_options.enable_epoch_system=(mode=="default");
      o.allow_concurrent_memtable_write=false;
      o.memtable_factory.reset(rk::NewHashLinkListRepFactory(32768,0,4096,false,32));
      o.prefix_extractor.reset(rk::NewNoopTransform());
      o.memtable_whole_key_filtering=true;
      o.memtable_prefix_bloom_size_ratio=.02;
      o.disable_auto_compactions=true;
      o.write_buffer_size=4U<<20;
      o.compression=rk::kNoCompression;
      std::vector<rk::ColumnFamilyDescriptor> desc;
      desc.emplace_back(rk::kDefaultColumnFamilyName,rk::ColumnFamilyOptions(o));
      if (mode=="native") desc.emplace_back("index",rk::ColumnFamilyOptions(o));
      check(rk::DB::Open(o,path,desc,&s->handles,&s->db));
    }
    auto* engine=static_cast<rk::DBImpl*>(s->db)->epoch_engine();
    require((engine!=nullptr)==(mode=="mixed"),"unexpected epoch routing");
    if (engine) require(engine->column_family()->GetID()==cf(1)->GetID(),"epoch not on index CF");
    require(int(s->handles.size())==columns(),"CF count");
    for (int j=0;j<columns();++j) {
      const auto opts=s->db->GetOptions(cf(j));
      const bool hashed=mode!="mixed" || j==1;
      require(string(opts.memtable_factory->Name())==(hashed?"HashLinkListRepFactory":"SkipListFactory"),
              "wrong memtable");
      require(cf(j)->GetName()==(j==0?"default":"index"),"wrong CF name");
    }
    ++count.opens;
  }
  void put(int j,int id,int rev) {
    string v(80,0);
    for (int i=0;i<80;++i) v[i]=char(i*19+id*31+rev*7+j*41);
    check(s->db->Put(write,cf(j),key(id),v));
    expected[j][id]=v;
    ++count.puts;
  }
  void erase(int j,int id) {
    check(s->db->Delete(write,cf(j),key(id)));
    expected[j].erase(id);
    ++count.deletes;
  }
  void range(int j,int a,int b) {
    check(s->db->DeleteRange(write,cf(j),key(a),key(b)));
    auto& r=expected[j];
    r.erase(r.lower_bound(a),r.lower_bound(b));
    ++count.ranges;
  }
  void save() {
    auto* p=s->db->GetSnapshot();
    require(p!=nullptr,"snapshot unavailable");
    if (!history.empty()) require(p->GetSequenceNumber()>history.back().snapshot->GetSequenceNumber(),
                                  "non-increasing snapshots");
    history.push_back({p,expected});
    ++count.snapshots;
  }
  void release() {
    for (auto& v:history) s->db->ReleaseSnapshot(v.snapshot);
    history.clear();
  }
  void flush(bool only_ranges=false) {
    rk::FlushOptions f;
    f.wait=true;
    for (int j=0;j<columns();++j) {
      check(s->db->Flush(f,cf(j)));
      ++count.flushes;
      count.range_only+=only_ranges;
    }
    if (mode=="mixed") {
      auto* engine=static_cast<rk::DBImpl*>(s->db)->epoch_engine();
      check(engine->WaitForCompactionDrain(180000));
      require(engine->TEST_CoordinatorIdle(),"compaction drain");
      ++count.epoch_flushes;
    }
  }
  // Hold immutable memtables before any background flush is allowed.
  void freeze(const string& stage) {
    check(s->db->PauseBackgroundWork());
    try {
      rk::FlushOptions f;
      f.wait=false;
      f.allow_write_stall=true;
      for (int j=0;j<columns();++j) {
        check(s->db->Flush(f,cf(j)));
        uint64_t n=0;
        require(s->db->GetIntProperty(cf(j),rk::DB::Properties::kNumImmutableMemTable,&n)
                && n==1, "no frozen memtable");
        require(s->db->GetIntProperty(cf(j),rk::DB::Properties::kNumEntriesActiveMemTable,&n)
                && n==0, "active table not empty");
        ++count.frozen;
      }
      verify(stage);
    } catch (...) {
      check(s->db->ContinueBackgroundWork());
      throw;
    }
    check(s->db->ContinueBackgroundWork());
  }

  void point(int j,const Rows& rows,const rk::Status& status,rk::Slice got,int id,
             bool snapshot,bool batch) {
    auto it=rows.find(id);
    bool hit=it!=rows.end();
    bool ok=hit ? status.ok() && got==rk::Slice(it->second) : status.IsNotFound();
    if (!ok) {
      std::cerr << (batch?"MultiGet ":"Get ") << context(j,id)
                << " expected=" << (hit?"value":"missing")
                << " actual=" << status.ToString() << " bytes=" << got.size() << "\n";
      if (batch) ++count.batch_errors;
      else ++count.get_errors;
    }
    if (batch) ++count.batch_keys;
    else {
      ++count.checks;
      count.old_checks+=snapshot;
    }
    count.mix(id*2+status.ok());
    if (status.ok()) for (unsigned char c:got.ToString()) count.mix(c);
  }
  void points(int j,const Rows& rows,const rk::ReadOptions& ro) {
    constexpr int n=257;
    std::array<string,n> storage;
    std::array<rk::Slice,n> keys;
    std::array<rk::PinnableSlice,n> values;
    std::array<rk::Status,n> states;
    for (int id=0;id<n;++id) {
      storage[id]=key(id);
      keys[id]=storage[id];
      string got;
      const auto status=s->db->Get(ro,cf(j),keys[id],&got);
      point(j,rows,status,got,id,ro.snapshot!=nullptr,false);
    }
    s->db->MultiGet(ro,cf(j),n,keys.data(),values.data(),states.data(),true);
    for (int id=0;id<n;++id) {
      point(j,rows,states[id],values[id],id,ro.snapshot!=nullptr,true);
    }
    ++count.batches;
  }
  void valid(rk::Iterator& it,int j,const Rows& rows,Rows::const_iterator expected_it) {
    check(it.status());
    if (expected_it==rows.end()) {
      require(!it.Valid(),"unexpected extra row " + context(j,-1));
    } else {
      int id=expected_it->first;
      require(it.Valid() && it.key()==rk::Slice(key(id)) && it.value()==rk::Slice(expected_it->second),
              "iterator " + context(j,id));
    }
  }
  void traverse(rk::Iterator& it,int j,const Rows& rows) {
    it.SeekToFirst();
    for(auto p=rows.begin();p!=rows.end();++p) {
      valid(it,j,rows,p);
      it.Next();
      ++count.rows;
    }
    valid(it,j,rows,rows.end());
    it.SeekToLast();
    for(auto p=rows.end();p!=rows.begin();) {
      valid(it,j,rows,--p);
      it.Prev();
      ++count.rows;
    }
    valid(it,j,rows,rows.end());
    count.scans+=2;
    for (int id:{0,1,13,31,32,33,47,48,49,62,63,64,65,95,96,97,127,128,129,159,
                 160,161,190,191,192,206,207,208,209,219,220,221,223,224,225,254,255,256}) {
      it.Seek(key(id));
      valid(it,j,rows,rows.lower_bound(id));
      it.SeekForPrev(key(id));
      auto p=rows.upper_bound(id);
      valid(it,j,rows,p==rows.begin()?rows.end():--p);
      count.seeks+=2;
    }
  }
  void verify(const string& stage) {
    for (size_t i=0;i<=history.size();++i) {
      const bool latest=i==history.size();
      phase=stage+(latest?" latest":" snapshot-"+std::to_string(i));
      auto& model=latest?expected:history[i].rows;
      rk::ReadOptions ro;
      ro.snapshot=latest?nullptr:history[i].snapshot;
      for (int j=0;j<columns();++j) {
        points(j,model[j],ro);
        rk::ReadOptions scan=ro;
        scan.total_order_seek=true;
        Iter it(s->db->NewIterator(scan,cf(j)));
        traverse(*it,j,model[j]);
      }
    }
  }

 public:
  Fixture(const string& m,const string& p) : mode(m),path(p) {}
  ~Fixture() { release(); }
  int test() {
    open(true);
    for(int j=0;j<columns();++j) {
      for(int i=0;i<256;++i) if(i!=13) put(j,i,0);
    }
    save();
    for (int j=0;j<columns();++j)
      for (int rev=1;rev<=64;++rev) put(j,63,rev);
    save();
    verify("active-versions");
    freeze("immutable-versions");
    flush();
    verify("flushed-versions");

    // Pure range flush, including leading and trailing keyspace edges.
    for(int j=0;j<columns();++j) {
      range(j,0,1);
      range(j,32,64);
      range(j,160,191);
      range(j,255,256);
    }
    save();
    verify("range-only-active");
    freeze("range-only-immutable");
    flush(true);
    verify("range-only-flushed");

    // Leave a live iterator pinned to a pre-mutation snapshot across a flush.
    std::vector<Iter> pinned;
    for(int j=0;j<columns();++j) {
      rk::ReadOptions ro;
      ro.total_order_seek=true;
      ro.snapshot=history.back().snapshot;
      pinned.emplace_back(s->db->NewIterator(ro,cf(j)));
      pinned.back()->Seek(key(63));
      valid(*pinned.back(),j,history.back().rows[j],history.back().rows[j].lower_bound(63));
    }
    for(int j=0;j<columns();++j) {
      put(j,63,70);
      put(j,32,70);
      range(j,48,96);
      range(j,95,128);
      put(j,64,71);
      erase(j,128);
      erase(j,13);
      put(j,159,72);
    }
    save();
    for(int j=0;j<columns();++j) {
      put(j,63,73);
      range(j,208,220);
      range(j,220,224);
      put(j,220,74);
      put(j,255,75);
    }
    verify("mixed-active");
    freeze("mixed-immutable");
    flush();
    verify("mixed-flushed");
    phase="pinned";
    for(int j=0;j<columns();++j) {
      traverse(*pinned[j],j,history[2].rows[j]);
      ++count.pinned;
    }
    pinned.clear();
    release();
    s.reset();
    open(false);
    verify("reopen");
    save();
    for(int j=0;j<columns();++j) range(j,0,256);
    flush(true);
    verify("empty-latest");
    for(int j=0;j<columns();++j) {
      put(j,0,80);
      put(j,32,81);
      put(j,96,82);
      put(j,255,83);
    }
    flush();
    verify("after-reinsert");
    release();
    s.reset();
    open(false);
    verify("final-reopen");
    s.reset();
    count.report();
    return count.get_errors || count.batch_errors ? 3 : 0;
  }
};
} // namespace

int main(int argc,char** argv) {
  if (argc!=3) return 2;
  try {
    return Fixture(argv[1],argv[2]).test();
  } catch(const std::exception& ex) {
    std::cerr << "failed " << ex.what() << "\n";
    return 1;
  }
}
