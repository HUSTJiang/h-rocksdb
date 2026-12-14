#include "engine.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>
#include <numeric>
#include <thread>
#include <unordered_map>
#include "core/timer.h"
#include "core/client.h"

using namespace std;
using Clock = chrono::steady_clock;
atomic<uint64_t> ops_cnt[5]{}, ops_time[5]{};
constexpr unsigned fields = 10, width = 100, stripes = 4096;
using Expected = array<char, fields>;
const array<string, fields> names = {"field0", "field1", "field2", "field3", "field4",
                                     "field5", "field6", "field7", "field8", "field9"};
void require(bool ok, const char* message) { if (!ok) throw runtime_error(message); }
uint64_t numeric_key(const char* key, size_t n) {
  require(n == 32 && !memcmp(key, "user", 4), "invalid native key");
  uint64_t id;
  auto result = from_chars(key + 4, key + n, id);
  require(result.ec == errc{} && result.ptr == key + n, "invalid numeric suffix");
  return id;
}
struct Event { uint64_t hashed_key; unsigned field; char value; };
struct Stripe { mutex lock; vector<Event> committed; };
struct Sample {
  uint64_t trace = 1469598103934665603ULL;
  array<array<uint64_t, 2001>, 2> histogram{};
  unsigned last = 0;
  void observe(const string& key, unsigned tag, unsigned payload) {
    require(key.size() == 32, "wrong key length");
    uint64_t h = trace;
    for (unsigned i = 0; i < 32; i += 8) {
      uint64_t word;
      memcpy(&word, key.data() + i, 8);
      h = (h ^ word) * 1099511628211ULL;
    }
    trace = (h ^ (tag + 2 * payload)) * 1099511628211ULL;
    last = tag;
  }
};
thread_local Sample local;
class Binding : public ycsbc::DB {
 public:
  Engine* engine;
  array<Stripe, stripes> writers;
  explicit Binding(Engine* e) : engine(e) {}
  int Insert(const string&, const string& k, vector<KVPair>& v) override {
    require(k.size() == 32 && v.size() == fields, "invalid insert");
    string row;
    row.reserve(fields * width);
    for (unsigned i = 0; i < fields; ++i) {
      require(v[i].first == names[i] && v[i].second.size() == width, "insert field");
      row += v[i].second;
    }
    put_row(engine, k, row);
    return kOK;
  }
  int Read(const string&, const string& k, const vector<string>* projection, vector<KVPair>& result) override {
    require(!projection, "expected all fields");
    string row;
    if (!get_row(engine, k, row)) return kErrorNoData;
    require(row.size() == fields * width, "invalid packed record");
    result.reserve(fields);
    for (unsigned i = 0; i < fields; ++i)
      result.emplace_back(names[i], row.substr(i * width, width));
    local.observe(k, 0, 0);
    return kOK;
  }
  int Update(const string&, const string& k, vector<KVPair>& v) override {
    require(v.size() == 1 && v[0].first.size() == 6 && v[0].second.size() == width, "update shape");
    unsigned f = unsigned(v[0].first.back() - '0');
    require(f < fields && v[0].first == names[f], "unknown update field");
    auto key = numeric_key(k.data(), k.size());
    auto& stripe = writers[key % stripes];
    lock_guard<mutex> guard(stripe.lock);
    string row;
    if (!get_row(engine, k, row)) return kErrorNoData;
    require(row.size() == fields * width, "update record length");
    row.replace(f * width, width, v[0].second);
    put_row(engine, k, row);
    stripe.committed.push_back({key, f, v[0].second[0]});
    local.observe(k, 1, 256 * f + static_cast<unsigned char>(v[0].second[0]));
    return kOK;
  }
  int Delete(const string&, const string&) override { throw runtime_error("unexpected delete"); }
  int Scan(const string&, const string&, int, const vector<string>*, vector<vector<KVPair>>&) override {
    throw runtime_error("unexpected scan");
  }
};
struct Oracle {
  unordered_map<uint64_t, unsigned> ids;
  vector<Expected> data;
  vector<bool> seen;
  size_t rows = 0;
  Oracle(unsigned n, unsigned load_seed) : data(n), seen(n, false) {
    ids.reserve(n);
    mt19937_64 values(uint64_t(load_seed) + 0xa5b113);
    for (unsigned i = 0; i < n; ++i) {
      require(ids.emplace(utils::FNVHash64(i), i).second, "key collision");
      for (auto& c : data[i]) c = static_cast<char>(33 + values() % 94);
    }
  }
  static void visit(void* opaque, const char* key, size_t n, const char* value, size_t len) {
    auto& o = *static_cast<Oracle*>(opaque);
    unsigned id = o.ids.at(numeric_key(key, n));
    require(!o.seen[id] && len == fields * width, "duplicate or malformed result");
    o.seen[id] = true;
    ++o.rows;
    for (unsigned j = 0; j < fields; ++j) {
      auto* b = value + j * width;
      require(all_of(b, b + width, [&](char c) { return c == o.data[id][j]; }), "wrong persisted field");
    }
  }
};
struct Io { uint64_t read = 0, write = 0; };
Io proc_io() {
  ifstream file("/proc/self/io");
  Io result;
  string key;
  uint64_t n;
  bool r = false, w = false;
  while (file >> key >> n) {
    if (key == "read_bytes:") { result.read = n; r = true; }
    if (key == "write_bytes:") { result.write = n; w = true; }
  }
  require(r && w, "process I/O counters");
  return result;
}
int main(int argc, char** argv) try {
  require(argc == 11, "DB SPEC N OPS THREADS WARM LOAD_SEED REQUEST_SEED CACHE RESTART");
  const string path = argv[1];
  const unsigned n = stoul(argv[3]), ops = stoul(argv[4]), threads = stoul(argv[5]), warm = stoul(argv[6]);
  const unsigned load_seed = stoul(argv[7]), request_seed = stoul(argv[8]);
  int cache = stoi(argv[9]), restart = stoi(argv[10]);
  require(n > 255 && ops && threads && !(ops % threads) && !(warm % threads), "bad configuration");
  utils::Properties props;
  ifstream spec(argv[2]); require(bool(spec), "missing workload file"); props.Load(spec);
  props.SetProperty("recordcount", to_string(n)); props.SetProperty("operationcount", to_string(ops));
  props.SetProperty("keylength", "32"); props.SetProperty("fieldcount", "10");
  props.SetProperty("fieldlength", "100"); props.SetProperty("insertorder", "hashed");
  props.SetProperty("writeallfields", "false"); props.SetProperty("readallfields", "true");
  require(props.GetProperty("requestdistribution") == "zipfian", "expected scrambled Zipf");
  Binding db(open_engine(path, true, cache, restart));
  utils::Seed(load_seed);
  {
    ycsbc::CoreWorkload w; w.Init(props); ycsbc::Client client(db, w);
    for (unsigned i = 0; i < n; ++i) require(client.DoInsert(), "load failed");
  }
  drain_engine(db.engine);
  auto initial_size = sst_bytes(db.engine);
  close_engine(db.engine);
  db.engine = open_engine(path, false, cache, restart);
  utils::Properties warm_props = props;
  warm_props.SetProperty("readproportion", "1"); warm_props.SetProperty("updateproportion", "0");
  vector<thread> workers;
  for (unsigned j = 0; j < threads; ++j) workers.emplace_back([&, j] {
    utils::Seed(11 * 65537ULL + j);
    ycsbc::CoreWorkload w; w.Init(warm_props); ycsbc::Client client(db, w);
    for (unsigned i = 0; i < warm / threads; ++i) require(client.DoTransaction(), "warmup miss");
  });
  for (auto& t : workers) t.join();
  workers.clear();
  vector<Sample> samples(threads);
  atomic<unsigned> ready{0};
  atomic<bool> go{false};
  for (unsigned j = 0; j < threads; ++j) workers.emplace_back([&, j] {
    utils::Seed(request_seed * 65537ULL + j);
    ycsbc::CoreWorkload w; w.Init(props); ycsbc::Client client(db, w);
    ++ready;
    while (!go.load()) this_thread::yield();
    for (unsigned i = 0; i < ops / threads; ++i) {
      auto start = Clock::now();
      require(client.DoTransaction(), "transaction error or miss");
      auto ns = chrono::duration_cast<chrono::nanoseconds>(Clock::now() - start).count();
      ++local.histogram[local.last][min<int64_t>(2000, (ns + 999) / 1000)];
    }
    samples[j] = local;
  });
  while (ready.load() != threads) this_thread::yield();
  auto io0 = proc_io();
  auto t0 = Clock::now();
  go = true;
  for (auto& t : workers) t.join();
  auto t1 = Clock::now();
  auto io1 = proc_io();
  drain_engine(db.engine);
  auto t2 = Clock::now();
  auto io2 = proc_io();
  auto final_size = sst_bytes(db.engine);
  close_engine(db.engine);
  db.engine = open_engine(path, false, cache, restart);
  Oracle oracle(n, load_seed);
  size_t updates = 0;
  for (const auto& stripe : db.writers) {
    for (const auto& ev : stripe.committed) oracle.data.at(oracle.ids.at(ev.hashed_key))[ev.field] = ev.value;
    updates += stripe.committed.size();
  }
  visit_rows(db.engine, &oracle, Oracle::visit);
  require(oracle.rows == n, "persisted population");
  vector<ycsbc::DB::KVPair> missing;
  require(db.Read("", string(32, '?'), nullptr, missing) == ycsbc::DB::kErrorNoData, "absent read succeeded");
  close_engine(db.engine);
  cout << "RESULT records=" << oracle.rows << " initial_sst=" << initial_size << " final_sst=" << final_size
       << " seconds=" << chrono::duration<double>(t1-t0).count()
       << " inclusive_seconds=" << chrono::duration<double>(t2-t0).count() << " read_bytes=" << io1.read-io0.read
       << " write_bytes=" << io1.write-io0.write << " drain_read_bytes=" << io2.read-io1.read
       << " drain_write_bytes=" << io2.write-io1.write;
  for (unsigned op = 0; op < 2; ++op) {
    array<uint64_t, 2001> h{};
    for (const auto& s : samples)
      for (size_t j = 0; j < h.size(); ++j) h[j] += s.histogram[op][j];
    auto count = accumulate(h.begin(), h.end(), uint64_t{0});
    require(count == (op ? updates : ops-updates), "operation count mismatch");
    unsigned q = 0;
    for (uint64_t sum = 0; q < h.size(); ++q) { sum += h[q]; if (sum * 100 >= count * 99) break; }
    // The last histogram bin represents all rounded latencies >= 2,000 us.
    cout << (op ? " update=" : " read=") << count << (op ? " update_p99=" : " read_p99=") << q;
  }
  cout << endl;
  for (unsigned j = 0; j < threads; ++j) cout << "TRACE " << j << " " << samples[j].trace << endl;
  return 0;
} catch (const exception& e) { cerr << e.what() << endl; return 2; }
