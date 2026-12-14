// A shared YCSB-C binding for the full-value point adapters.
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
using Histogram = std::array<uint64_t, 2001>;
constexpr int threads = 8;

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
};

class Binding final : public ycsbc::DB {
 public:
  Binding(void* db, Oracle& oracle) : ref_(e2_thread(db)), oracle_(oracle) {
    require(ref_ != nullptr, "worker");
  }
  ~Binding() override { e2_unthread(ref_); }

  int Insert(const string&, const string& key, vector<KVPair>& values) override {
    oracle_.append(key, values);
    return e2_put(ref_, bytes(key), bytes(values[0].second)) == 1 ? kOK : kErrorConflict;
  }

  int Read(const string&, const string& key, const vector<string>* fields,
           vector<KVPair>& out) override {
    require(!fields, "expected read-all");
    const auto id = id_of(key);
    require(id < oracle_.chars.size(), "id out of range");
    unsigned char value[80], expected[80];
    require(e2_get(ref_, bytes(key), value) == 1, "missing row");
    std::memset(expected, oracle_.chars[id], sizeof(expected));
    require(std::memcmp(value, expected, sizeof(value)) == 0, "wrong value");
    out.emplace_back("field0", string(reinterpret_cast<char*>(value), sizeof(value)));
    hash = (hash ^ (id * 5 + 1)) * 1099511628211ULL;
    ++hits;
    return kOK;
  }
  int Update(const string&, const string&, vector<KVPair>&) override { std::abort(); }
  int Delete(const string&, const string&) override { std::abort(); }
  int Scan(const string&, const string&, int, const vector<string>*,
           vector<vector<KVPair>>&) override { std::abort(); }

  uint64_t hash = 1469598103934665603ULL;
  uint64_t hits = 0;

 private:
  void* ref_;
  Oracle& oracle_;
};

void read_phase(void* db, Oracle& oracle, const utils::Properties& props,
                const char* name, uint64_t seed, int ops) {
  std::atomic<int> ready{0};
  std::atomic<bool> start{false};
  vector<std::thread> workers;
  std::array<uint64_t, threads> hashes{};
  std::array<Histogram, threads> hist{};
  const auto previous = ops_cnt[ycsbc::READ].load();
  for (int j = 0; j < threads; ++j) {
    workers.emplace_back([&, j] {
      Binding binding(db, oracle);
      utils::Seed(seed * 65537 + j);
      ycsbc::CoreWorkload w;
      w.Init(props);
      ycsbc::Client c(binding, w);
      ++ready;
      while (!start.load()) std::this_thread::yield();
      for (int i = 0; i < ops / threads; ++i) {
        auto begin = Clock::now();
        require(c.DoTransaction(), "read transaction");
        auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                      Clock::now() - begin).count();
        ++hist[j][std::min<int64_t>(2000, (ns + 999) / 1000)];
      }
      require(binding.hits == uint64_t(ops / threads), "worker read count");
      hashes[j] = binding.hash;
    });
  }
  while (ready != threads) std::this_thread::yield();
  auto begin = Clock::now();
  start = true;
  for (auto& w : workers) w.join();
  auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                Clock::now() - begin).count();
  require(ops_cnt[ycsbc::READ].load() - previous == uint64_t(ops), "YCSB count");
  Histogram total{};
  for (int j = 0; j < threads; ++j) {
    std::printf("%s worker=%d reads=%d digest=%lu\n", name, j, ops / threads, hashes[j]);
    for (size_t i = 0; i < total.size(); ++i) total[i] += hist[j][i];
  }
  std::printf("%s reads=%d ns=%ld histogram", name, ops, ns);
  for (size_t i = 0; i < total.size(); ++i) {
    if (total[i]) std::printf(" %zu:%lu", i, total[i]);
  }
  std::printf("\n");
}
}  // namespace

int main(int argc, char** argv) {
  require(argc == 9, "load|run DB SPEC N LOAD_SEED READ_SEED WARM OPS");
  const bool load = string(argv[1]) == "load";
  require(load || string(argv[1]) == "run", "mode");
  const int n = std::stoi(argv[4]), warm = std::stoi(argv[7]), ops = std::stoi(argv[8]);
  require(n > 0 && warm > 0 && ops > 0 && !(warm % threads || ops % threads),
          "population and operation counts");
  utils::Properties p;
  std::ifstream spec(argv[3]);
  require(spec && p.Load(spec) && p.GetProperty("requestdistribution") == "zipfian"
              && p.GetProperty("readproportion") == "1", "workload C");
  p.SetProperty("recordcount", std::to_string(n));
  p.SetProperty("operationcount", std::to_string(ops));
  p.SetProperty("fieldcount", "1");
  p.SetProperty("fieldlength", "80");
  p.SetProperty("keylength", "32");
  p.SetProperty("insertorder", "hashed");
  void* db = e2_open(argv[2], load);
  require(db, "database open");
  utils::Seed(std::stoull(argv[5]));
  ycsbc::CoreWorkload w;
  w.Init(p);
  Oracle oracle;
  oracle.chars.reserve(n);
  if (load) {
    {
      Binding binding(db, oracle);
      ycsbc::Client c(binding, w);
      for (int i = 0; i < n; ++i) require(c.DoInsert(), "insert");
    }
    require(e2_drain(db) == 1, "drain");
  } else {
    // Reproduce the oracle from the load seed without looking up any records.
    for (int i = 0; i < n; ++i) {
      auto key = w.NextSequenceKey();
      vector<ycsbc::DB::KVPair> v;
      w.BuildValues(v);
      oracle.append(key, v);
    }
    read_phase(db, oracle, p, "warm", 11, warm);
    read_phase(db, oracle, p, "timed", std::stoull(argv[6]), ops);
    ycsbc::CoreWorkload verify;
    verify.Init(p);
    Binding audit(db, oracle);
    for (int i = 0; i < n; ++i) {
      vector<ycsbc::DB::KVPair> out;
      require(audit.Read("", verify.NextSequenceKey(), nullptr, out) == ycsbc::DB::kOK,
              "post-run check");
    }
    std::printf("verified=%lu\n", audit.hits);
  }
  e2_close(db);
  std::printf("oracle=%lu rows=%zu\n", oracle.digest, oracle.chars.size());
}
