// Single-client YCSB-C D, E and F with a matched insertion frontier.
#include "scan.h"
#include <numeric>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#include "adapter.h"
#include "core/timer.h"
#include "core/client.h"

std::atomic<uint64_t> ops_cnt[5]{}, ops_time[5]{};

namespace {
using Clock = std::chrono::steady_clock;
using std::string;
using std::vector;

void require(bool ok, const char* reason) {
  if (!ok) {
    std::fprintf(stderr, "failed: %s\n", reason);
    std::abort();
  }
}

const unsigned char* bytes(const string& s) {
  return reinterpret_cast<const unsigned char*>(s.data());
}

uint64_t id_of(const string& key) {
  require(key.size() == 32, "key length");
  uint64_t id;
  std::memcpy(&id, key.data() + 8, sizeof(id));
  return id;
}

// The compact generator produces exactly 80 copies of one random character.
// Keep one byte per ID so every response can be checked under the same cap.
struct Oracle {
  vector<unsigned char> chars;
  uint64_t digest = 1469598103934665603ULL;
  void append(const string& key, const vector<ycsbc::DB::KVPair>& values) {
    require(id_of(key) == chars.size() && values.size() == 1, "load order");
    const auto& v = values.front().second;
    require(v.size() == 80 && v.find_first_not_of(v[0]) == string::npos,
            "unexpected field format");
    chars.push_back(v[0]);
    for (unsigned char c : key) digest = (digest ^ c) * 1099511628211ULL;
    digest = (digest ^ chars.back()) * 1099511628211ULL;
  }
  // The E reference order contains every possible insert. A seek skips IDs
  // not yet acknowledged. Sort by byte-ordered hashed prefix, then ID.
  vector<uint32_t> ids, ranks;
  void prepare_order(uint32_t upper) {
    ids.resize(upper);
    ranks.resize(upper);
    std::iota(ids.begin(), ids.end(), 0u);
    std::sort(ids.begin(), ids.end(), [](uint64_t a, uint64_t b) {
      auto x = utils::Hash(a), y = utils::Hash(b);
      int cmp = std::memcmp(&x, &y, 8);
      return cmp ? cmp < 0 : std::memcmp(&a, &b, 8) < 0;
    });
    for (uint32_t i = 0; i < upper; ++i) ranks[ids[i]] = i;
  }
  void verify(uint64_t id, const unsigned char* row) const {
    require(id < chars.size(), "unacknowledged ID");
    unsigned char expected[80];
    std::memset(expected, chars[id], 80);
    require(std::memcmp(expected, row, 80) == 0, "row mismatch");
  }
};

struct Sample {
  uint64_t digest = 1469598103934665603ULL, read_calls = 0, inserts = 0,
           updates = 0, scans = 0, requested = 0, rows = 0, latest = 0,
           new_reads = 0, last_read = 0;
  bool write = false;
  void record(unsigned op, uint64_t id, unsigned arg = 0) {
    digest = (digest ^ ((id << 16) + (op << 8) + arg)) * 1099511628211ULL;
  }
};

class Binding final : public ycsbc::DB {
 public:
  Binding(void* db, Oracle& oracle, Sample& s)
      : ref_(e2_thread(db)), oracle_(oracle), s_(s), n_(oracle.chars.size()) {
    require(ref_, "worker");
  }
  ~Binding() override { e2_unthread(ref_); }

  int Insert(const string&, const string& key, vector<KVPair>& values) override {
    oracle_.append(key, values);
    require(e2_put(ref_, bytes(key), bytes(values[0].second)) == 1, "insert");
    ++s_.inserts;
    s_.record(1, id_of(key), values[0].second[0]);
    s_.write = true;
    return kOK;
  }
  int Read(const string&, const string& key, const vector<string>* fields,
           vector<KVPair>& out) override {
    require(!fields, "read-all expected");
    const auto id = id_of(key);
    unsigned char value[80];
    require(e2_get(ref_, bytes(key), value) == 1, "missing row");
    oracle_.verify(id, value);
    out.emplace_back("field0", string(reinterpret_cast<char*>(value), sizeof(value)));
    s_.latest += id + 1 == oracle_.chars.size();
    s_.new_reads += id >= n_;
    ++s_.read_calls;
    s_.last_read = id;
    s_.record(2, id);
    return kOK;
  }
  int Update(const string&, const string& key, vector<KVPair>& values) override {
    auto id = id_of(key);
    require(id == s_.last_read && id < n_ && values.size() == 1 && values[0].first == "field0",
            "RMW key/field");
    const auto& v = values[0].second;
    require(v.size() == 80 && v.find_first_not_of(v[0]) == string::npos, "RMW value");
    require(e2_put(ref_, bytes(key), bytes(v)) == 1, "RMW put");
    oracle_.chars[id] = v[0];
    s_.record(3, id, v[0]);
    s_.write = true;
    ++s_.updates;
    return kOK;
  }
  int Scan(const string&, const string& key, int count, const vector<string>* fields,
           vector<vector<KVPair>>& out) override {
    const auto id = id_of(key);
    require(!fields && count >= 1 && count <= 100 && id < oracle_.chars.size(), "scan request");
    Row rows[100];
    int actual = ordered_range(ref_, bytes(key), count, rows);
    require(actual > 0 && actual <= count, "scan cursor");
    size_t rank = oracle_.ranks.at(id);
    out.reserve(actual);
    for (int i = 0; i < count; ++i) {
      while (rank < oracle_.ids.size() && oracle_.ids[rank] >= oracle_.chars.size()) ++rank;
      if (rank == oracle_.ids.size()) break;
      require(i < actual, "short scan");
      const uint64_t want = oracle_.ids[rank++], hash = utils::Hash(want);
      const auto& row = rows[i];
      require(!std::memcmp(row.key, &hash, 8) && !std::memcmp(row.key + 8, &want, 8) &&
              !std::memcmp(row.key + 16, "0000000000000000", 16), "scan key/order");
      oracle_.verify(want, row.value);
      out.emplace_back();
      out.back().emplace_back("field0", string(reinterpret_cast<const char*>(row.value), 80));
    }
    require(int(out.size()) == actual, "excess rows at end");
    ++s_.scans;
    s_.requested += count;
    s_.rows += actual;
    s_.record(4, id, count);
    return kOK;
  }
  int Delete(const string&, const string&) override { std::abort(); }

 private:
  void* ref_;
  Oracle& oracle_;
  Sample& s_;
  size_t n_;
};

void phase(void* db, Oracle& oracle, const utils::Properties& props, uint64_t seed,
           int ops, bool measured) {
  Sample sample;
  // Reserve a distinct overflow bin above 999,999 us. No clipping at 2 ms.
  constexpr unsigned limit = 1000000;
  vector<uint32_t> hist[2];
  for (auto& h : hist) h.resize(limit + 1);
  for (auto& counter : ops_cnt) counter = 0;
  utils::Seed(seed * 65537);
  ycsbc::CoreWorkload w;
  w.Init(props);
  Clock::time_point t0, t1;
  {
    Binding binding(db, oracle, sample);
    ycsbc::Client c(binding, w);
    t0 = Clock::now();
    for (int i = 0; i < ops; ++i) {
      sample.last_read = UINT64_MAX;
      sample.write = false;
      const auto begin = Clock::now();
      require(c.DoTransaction(), "transaction failed");
      auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count();
      ++hist[sample.write][std::min<int64_t>(limit, (ns + 999) / 1000)];
    }
    t1 = Clock::now();
  }
  if (measured) require(e2_drain(db) == 1, "final drain");
  auto t2 = Clock::now();
  auto reads = ops_cnt[ycsbc::READ].load();
  require(sample.updates == ops_cnt[ycsbc::READMODIFYWRITE].load() &&
          sample.read_calls == reads + sample.updates &&
          sample.inserts == ops_cnt[ycsbc::INSERT].load() &&
          sample.scans == ops_cnt[ycsbc::SCAN].load() &&
          reads + sample.updates + sample.inserts + sample.scans == uint64_t(ops),
          "YCSB counters");
  std::printf("%s reads=%lu scans=%lu inserts=%lu rmws=%lu rows=%lu requested=%lu "
              "latest=%lu new_reads=%lu digest=%lu ns=%ld drained_ns=%ld\n",
              measured ? "timed" : "warm", reads, sample.scans, sample.inserts, sample.updates,
              sample.rows, sample.requested, sample.latest, sample.new_reads, sample.digest,
              std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count(),
              std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t0).count());
  if (measured) {
    for (int j = 0; j < 2; ++j) {
      std::printf("%s histogram", j ? "write" : "read");
      for (unsigned i = 0; i <= limit; ++i)
        if (hist[j][i]) std::printf(" %u:%u", i, hist[j][i]);
      std::printf("\n");
    }
  }
  std::fflush(stdout);
}
}  // namespace

int main(int argc, char** argv) {
  require(argc == 8, "DB SPEC N LOAD_SEED READ_SEED WARM OPS");
  int n = std::stoi(argv[3]), warm = std::stoi(argv[6]), ops = std::stoi(argv[7]);
  require(n > 0 && warm > 0 && ops > 0, "counts");
  utils::Properties p;
  std::ifstream spec(argv[2]);
  require(spec && p.Load(spec), "spec");
  p.SetProperty("recordcount", std::to_string(n));
  p.SetProperty("operationcount", std::to_string(ops));
  p.SetProperty("fieldcount", "1");
  p.SetProperty("fieldlength", "80");
  p.SetProperty("keylength", "32");
  p.SetProperty("insertorder", "hashed");
  auto read_only = p;
  for (auto key : {"scanproportion", "insertproportion", "readmodifywriteproportion"})
    read_only.SetProperty(key, "0");
  read_only.SetProperty("readproportion", "1");
  read_only.SetProperty("requestdistribution", "zipfian");
  // The generator uses insertstart for the next fresh logical ID. Its
  // latest-key generator sees [0, n-1] initially and every committed insert.
  p.SetProperty("insertstart", std::to_string(n));
  utils::Seed(std::stoull(argv[4]));
  ycsbc::CoreWorkload initial;
  initial.Init(read_only);
  Oracle oracle;
  oracle.chars.reserve(n + ops);
  for (int i = 0; i < n; ++i) {
    vector<ycsbc::DB::KVPair> v;
    initial.BuildValues(v);
    oracle.append(initial.NextSequenceKey(), v);
  }
  std::printf("oracle=%lu rows=%d\n", oracle.digest, n);
  if (p.GetProperty("scanproportion") == "0.95") oracle.prepare_order(n + ops);
  void* db = e2_open(argv[1], 0);
  require(db, "open");
  phase(db, oracle, read_only, 11, warm, false);
  phase(db, oracle, p, std::stoull(argv[5]), ops, true);
  e2_close(db);
  db = e2_open(argv[1], 0);
  require(db, "reopen");
  Sample sample;
  {
    Binding verify(db, oracle, sample);
    ycsbc::CoreWorkload keys;
    keys.Init(read_only);
    for (size_t i = 0; i < oracle.chars.size(); ++i) {
      vector<ycsbc::DB::KVPair> out;
      verify.Read("", keys.NextSequenceKey(), nullptr, out);
    }
  }
  e2_close(db);
  require(sample.read_calls == oracle.chars.size(), "verified count");
  uint64_t final_hash = 1469598103934665603ULL;
  for (auto c : oracle.chars) final_hash = (final_hash ^ c) * 1099511628211ULL;
  std::printf("verified=%lu final_hash=%lu\n", sample.read_calls, final_hash);
}
