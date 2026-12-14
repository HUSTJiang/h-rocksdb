// Explicitly rotate one full table. Time only DB::Flush(wait=true).
// Measure only vector capacities observed within this call. Replaying
// every full row across three read views is outside the timed section.
#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <map>
#include <memory>
#include <thread>
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/table.h"
#ifdef ROUTE
#include "rocksdb/route_read_table.h"
#endif

namespace accounting {
std::atomic<size_t> iterators{0}, heads{0}, revisions{0}, expansions{0};
void reset() {
  iterators = heads = revisions = expansions = 0;
}
void index(size_t bytes) {
  iterators.fetch_add(1, std::memory_order_relaxed);
  heads.fetch_add(bytes, std::memory_order_relaxed);
}
void dense(size_t bytes) {
  expansions.fetch_add(1, std::memory_order_relaxed);
  revisions.fetch_add(bytes, std::memory_order_relaxed);
}
}  // namespace accounting
#include "linked.cc"
#include "cursor.cc"
#include "ahead.cc"
#include "inputs.inc"

using Factory = std::shared_ptr<rk::MemTableRepFactory>;
using Values = std::map<string, string>;
constexpr unsigned kHalf = total / 2;

static void check(rk::Status s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}

struct Database {
  rk::DB* db = nullptr;
  std::vector<rk::ColumnFamilyHandle*> handles;
  rk::ColumnFamilyHandle* cf() { return handles.at(1); }
  Database(const string& path, bool create, Factory factory) {
    rk::Options o;
    o.create_if_missing = o.create_missing_column_families = o.error_if_exists = create;
    o.allow_mmap_reads = true;
    o.allow_concurrent_memtable_write = false;
    o.max_open_files = -1;
    o.compression = rk::kNoCompression;
    o.write_buffer_size = 16U << 20;
    o.target_file_size_base = 4U << 20;
    o.max_background_jobs = 4;
    o.disable_auto_compactions = true;
    o.level_compaction_dynamic_level_bytes = false;
    rk::BlockBasedTableOptions b;
    b.block_size = 1024;
    b.block_restart_interval = 4;
    b.no_block_cache = true;
    b.filter_policy.reset(rk::NewBloomFilterPolicy(10, false));
    o.table_factory.reset(rk::NewBlockBasedTableFactory(b));
    rk::ColumnFamilyOptions empty(o);
#ifdef ROUTE
    o.epoch_slab_options.enable_epoch_system = true;
    o.epoch_slab_options.fanout = 4;
    o.epoch_slab_options.non_bottom_stages = 3;
    o.epoch_slab_options.target_file_size = 4U << 20;
    o.level0_file_num_compaction_trigger = o.level0_slowdown_writes_trigger =
        o.level0_stop_writes_trigger = 1000000;
    rk::RouteReadTableOptions t;
    t.block_size = 1024;
    t.hash_keys = {31, 47, 59, 71};
    o.table_factory.reset(rk::NewRouteReadTableFactory(t, 4));
#endif
    o.memtable_factory = std::move(factory);
    check(o.memtable_factory->ValidateOptions(o, o));
    check(rk::DB::Open(o, path, {{rk::kDefaultColumnFamilyName, empty},
                               {"index", rk::ColumnFamilyOptions(o)}}, &handles, &db));
    expect(!std::strcmp(db->GetOptions(cf()).memtable_factory->Name(), "VersionedHashMemTable"));
  }
  uint64_t active() {
    uint64_t value = 0;
    expect(db->GetIntProperty(cf(), "rocksdb.num-entries-active-mem-table", &value));
    return value;
  }
  void verify(const Values& want, const rk::Snapshot* snap) {
    rk::ReadOptions ro;
    ro.snapshot = snap;
    std::unique_ptr<rk::Iterator> it(db->NewIterator(ro, cf()));
    it->SeekToFirst();
    for (const auto& kv : want) {
      expect(it->Valid() && it->key()==kv.first && it->value()==kv.second);
      it->Next();
    }
    expect(!it->Valid());
    check(it->status());
  }
  ~Database() {
    for (auto h : handles) check(db->DestroyColumnFamilyHandle(h));
    delete db;
  }
};

static uint64_t stamp(clockid_t id) {
  timespec t{};
  expect(clock_gettime(id, &t) == 0);
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

static void run(const string& path, const Rows& rows, unsigned seed, unsigned pos,
                unsigned arm, const char* workload) {
  const char* names[] = {"linked", "cursor", "ahead"};
  constexpr size_t buckets = 65536;
  auto make = arm == 0 ? rk::NewLinkedHashMemTableFactory :
              arm == 1 ? rk::NewCursorHashMemTableFactory : rk::NewAheadHashMemTableFactory;
  uint64_t cpu, elapsed;
  size_t built, heads, extra, expanded;
  Values mid, current;
  {
    Database d(path, true, make(buckets));
    const rk::Snapshot* snap = nullptr;
    for (size_t i=0; i<rows.size(); i+=256) {
      rk::WriteBatch batch;
      for (unsigned j=0; j<256; ++j) {
        rk::Slice input(rows[i+j]);
        rk::Slice key, value;
        expect(rk::GetLengthPrefixedSlice(&input, &key) &&
               rk::GetLengthPrefixedSlice(&input, &value) && input.empty());
        key = rk::ExtractUserKey(key);
        check(batch.Put(d.cf(), key, value));
        current[key.ToString()] = value.ToString();
      }
      check(d.db->Write({}, &batch));
      if (i+256 == kHalf) {
        snap = d.db->GetSnapshot();
        mid = current;
      }
    }
    expect(snap && d.active()==total && d.db->GetLatestSequenceNumber()==total);
    rk::FlushOptions f;
    f.wait = true;
    accounting::reset();
    elapsed = stamp(CLOCK_MONOTONIC_RAW);
    cpu = stamp(CLOCK_PROCESS_CPUTIME_ID);
    check(d.db->Flush(f, d.cf()));
    cpu = stamp(CLOCK_PROCESS_CPUTIME_ID) - cpu;
    elapsed = stamp(CLOCK_MONOTONIC_RAW) - elapsed;
    built = accounting::iterators;
    heads = accounting::heads;
    extra = accounting::revisions;
    expanded = accounting::expansions;
    expect(d.active()==0 && built==1);
    expect(heads == current.size()*16 && extra == (arm ? 0 : total*8));
    expect(expanded == (arm ? 0 : 1));
    d.verify(mid, snap);
    d.verify(current, nullptr);
    d.db->ReleaseSnapshot(snap);
  }
  {
    Database reopened(path, false, make(buckets));
    reopened.verify(current, nullptr);
  }
  std::printf("%u,%s,%u,%s,%" PRIu64 ",%zu,%zu,%zu,%zu,%zu,%zu,%zu,%" PRIu64 ",%" PRIu64 "\n",
              seed,workload,pos,names[arm],digest(rows),rows.size(),mid.size(),current.size(),
              built,heads,expanded,extra,cpu,elapsed);
  std::fflush(stdout);
}

int main(int argc, char** argv) {
  expect(argc==5 && sizeof(void*)==8);
  const auto seed = unsigned(std::stoul(argv[2]));
  const auto i = unsigned(std::stoul(argv[3]));
  auto traces = generate(argv[1], seed);
  std::puts("seed,workload,position,arm,digest,records,half,keys,iterators,heads,expansions,rows,cpu_ns,wall_ns");
  for (unsigned k=0; k<2; ++k) {
    unsigned t = (i+k)%2;
    for (unsigned pos=0; pos<3; ++pos) {
      unsigned j=(pos + (i/2) + t)%3;
      unsigned arm=i%2 ? 2-j : j;
      run(string(argv[4])+"/"+std::to_string(k*3+pos), traces[t], seed, pos, arm,
          t ? "updates" : "distinct");
    }
  }
}
