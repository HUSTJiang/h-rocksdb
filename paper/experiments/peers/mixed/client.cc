// Mixed compact YCSB workloads over the same four point adapters as C.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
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
constexpr int threads = 8;
using Hist = std::array<uint64_t, 2001>;

void check(bool ok, const char* why) {
  if (!ok) {
    std::fprintf(stderr, "failed: %s\n", why);
    std::abort();
  }
}

const unsigned char* bytes(const string& s) {
  return reinterpret_cast<const unsigned char*>(s.data());
}

uint64_t id_of(const string& key) {
  check(key.size() == 32, "key length");
  uint64_t id;
  std::memcpy(&id, key.data() + 8, sizeof(id));
  return id;
}

// Low byte is the repeated field character. Bit 8 marks a concurrent put.
// The remaining bits count completed updates, avoiding an ABA in read checks.
struct Oracle {
  explicit Oracle(int records) : state(records) {}
  vector<std::atomic<uint64_t>> state;
  std::array<std::mutex, 32768> stripes;
  uint64_t digest = 1469598103934665603ULL;
  static constexpr uint64_t busy = 256;

  void init(ycsbc::CoreWorkload& w) {
    for (size_t i = 0; i < state.size(); ++i) {
      auto key = w.NextSequenceKey();
      vector<ycsbc::DB::KVPair> v;
      w.BuildValues(v);
      check(id_of(key) == i && v.size() == 1 && v[0].second.size() == 80 &&
            v[0].second.find_first_not_of(v[0].second[0]) == string::npos, "initial row");
      state[i] = v[0].second[0];
      for (unsigned char c : key) digest = (digest ^ c) * 1099511628211ULL;
      digest = (digest ^ state[i]) * 1099511628211ULL;
    }
  }
};

struct Sample {
  Hist latency[2]{};
  uint64_t hash = 1469598103934665603ULL;
  uint64_t reads = 0, writes = 0, overlaps = 0;
  unsigned last = 0;
};

class Binding final : public ycsbc::DB {
 public:
  Binding(void* db, Oracle& oracle) : db_(db), worker_(e2_thread(db)), oracle_(oracle) {
    check(worker_ != nullptr, "worker handle");
  }
  ~Binding() override { e2_unthread(worker_); }

  int Read(const string&, const string& key, const vector<string>* fields,
           vector<KVPair>& out) override {
    const auto id = id_of(key);
    check(!fields && id < oracle_.state.size(), "read range");
    unsigned char row[80], expected[80];
    const auto before = oracle_.state[id].load();
    check(e2_get(worker_, bytes(key), row) == 1, "missing value");
    const auto after = oracle_.state[id].load();
    bool overlap = before != after || (before & Oracle::busy);
    // Overlapping readers may legitimately observe different write versions.
    // Check field format in that case and record the number of such reads.
    std::memset(expected, overlap ? row[0] : int(before & 255), sizeof(expected));
    check(row[0] >= 33 && row[0] <= 126 && !std::memcmp(row, expected, sizeof(row)),
          "read verification");
    out.emplace_back("field0", string(reinterpret_cast<char*>(row), sizeof(row)));
    sample.hash = (sample.hash ^ (id << 8)) * 1099511628211ULL;
    ++sample.reads;
    sample.overlaps += overlap;
    sample.last = 0;
    return kOK;
  }
  int Update(const string&, const string& key, vector<KVPair>& values) override {
    const auto id = id_of(key);
    check(id < oracle_.state.size() && values.size() == 1, "update range");
    const auto& value = values[0].second;
    check(value.size() == 80 && value.find_first_not_of(value[0]) == string::npos,
          "whole field replacement");
    {
      std::unique_lock<std::mutex> lock(oracle_.stripes[id % oracle_.stripes.size()],
                                        std::try_to_lock);
      if (!lock.owns_lock()) {
        // An idle xdb reference can prevent compaction from reaching a
        // quiescent state while the lock holder is waiting for space.
        // All bindings drop the handle before they block on a writer.
        e2_unthread(worker_);
        lock.lock();
        worker_ = e2_thread(db_);
        check(worker_ != nullptr, "renewed worker handle");
      }
      const uint64_t prior = oracle_.state[id].fetch_or(Oracle::busy);
      check(!(prior & Oracle::busy) && e2_put(worker_, bytes(key), bytes(value)) == 1, "put");
      oracle_.state[id] = (prior & ~uint64_t(511)) + 512 + value[0];
    }
    sample.hash = (sample.hash ^ ((id << 8) + value[0])) * 1099511628211ULL;
    ++sample.writes;
    sample.last = 1;
    return kOK;
  }
  int Insert(const string&, const string&, vector<KVPair>&) override { std::abort(); }
  int Delete(const string&, const string&) override { std::abort(); }
  int Scan(const string&, const string&, int, const vector<string>*,
           vector<vector<KVPair>>&) override { std::abort(); }
  Sample sample;

 private:
  void* db_;
  void* worker_;
  Oracle& oracle_;
};

void phase(void* db, Oracle& oracle, const utils::Properties& props, uint64_t seed,
           int ops, bool measured) {
  std::atomic<int> ready{0};
  std::atomic<bool> start{false};
  vector<std::thread> workers;
  std::array<Sample, threads> samples;
  auto prev_reads = ops_cnt[ycsbc::READ].load();
  auto prev_writes = ops_cnt[ycsbc::UPDATE].load();
  for (int j = 0; j < threads; ++j) {
    workers.emplace_back([&, j] {
      utils::Seed(seed * 65537 + j);
      ycsbc::CoreWorkload w;
      w.Init(props);
      Binding binding(db, oracle);
      ycsbc::Client c(binding, w);
      ++ready;
      while (!start.load()) std::this_thread::yield();
      for (int i = 0; i < ops / threads; ++i) {
        const auto begin = Clock::now();
        check(c.DoTransaction(), "failed transaction");
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            Clock::now() - begin).count();
        auto& sample = binding.sample;
        ++sample.latency[sample.last][std::min<int64_t>(2000, (ns + 999) / 1000)];
      }
      samples[j] = binding.sample;
    });
  }
  while (ready != threads) std::this_thread::yield();
  const auto t0 = Clock::now();
  start = true;
  for (auto& t : workers) t.join();
  const auto t1 = Clock::now();
  if (measured) check(e2_drain(db) == 1, "final drain");
  const auto t2 = Clock::now();
  const char* label = measured ? "timed" : "warm";
  const auto reads = ops_cnt[ycsbc::READ].load() - prev_reads;
  const auto writes = ops_cnt[ycsbc::UPDATE].load() - prev_writes;
  check(reads + writes == uint64_t(ops) && (measured || !writes), "transaction totals");
  std::printf("%s reads=%lu writes=%lu ns=%ld drained_ns=%ld\n", label, reads, writes,
              std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count(),
              std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t0).count());
  for (int j = 0; j < threads; ++j) {
    const auto& s = samples[j];
    std::printf("%s worker=%d reads=%lu writes=%lu digest=%lu overlap=%lu\n",
                label, j, s.reads, s.writes, s.hash, s.overlaps);
  }
  if (measured) {
    for (unsigned type : {0, 1}) {
      Hist total{};
      for (const auto& s : samples)
        for (size_t i = 0; i < total.size(); ++i) total[i] += s.latency[type][i];
      std::printf("%s histogram", type ? "write" : "read");
      for (size_t i = 0; i < total.size(); ++i)
        if (total[i]) std::printf(" %zu:%lu", i, total[i]);
      std::printf("\n");
    }
  }
}
}  // namespace

int main(int argc, char** argv) {
  check(argc == 8, "DB SPEC N LOAD_SEED READ_SEED WARM OPS");
  const int n = std::stoi(argv[3]), warm = std::stoi(argv[6]), ops = std::stoi(argv[7]);
  check(n > 0 && warm > 0 && ops > 0 && !(warm % threads || ops % threads), "counts");
  utils::Properties p;
  std::ifstream spec(argv[2]);
  check(spec && p.Load(spec) && p.GetProperty("requestdistribution") == "zipfian", "spec");
  p.SetProperty("recordcount", std::to_string(n));
  p.SetProperty("operationcount", std::to_string(ops));
  p.SetProperty("fieldcount", "1");
  p.SetProperty("fieldlength", "80");
  p.SetProperty("keylength", "32");
  p.SetProperty("insertorder", "hashed");
  auto read_only = p;
  read_only.SetProperty("readproportion", "1");
  read_only.SetProperty("updateproportion", "0");
  utils::Seed(std::stoull(argv[4]));
  ycsbc::CoreWorkload w;
  w.Init(read_only);
  Oracle oracle(n);
  oracle.init(w);
  std::printf("oracle=%lu rows=%d\n", oracle.digest, n);
  void* db = e2_open(argv[1], 0);
  check(db, "open");
  phase(db, oracle, read_only, 11, warm, false);
  phase(db, oracle, p, std::stoull(argv[5]), ops, true);
  e2_close(db);
  db = e2_open(argv[1], 0);
  check(db, "verify reopen");
  {
    Binding verify(db, oracle);
    ycsbc::CoreWorkload keys;
    keys.Init(read_only);
    for (int i = 0; i < n; ++i) {
      vector<ycsbc::DB::KVPair> out;
      check(verify.Read("", keys.NextSequenceKey(), nullptr, out) == ycsbc::DB::kOK, "verify");
    }
    check(verify.sample.reads == uint64_t(n) && !verify.sample.overlaps, "verification totals");
  }
  e2_close(db);
  std::printf("verified=%d\n", n);
}
