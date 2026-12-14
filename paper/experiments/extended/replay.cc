// Independent replay without a database, client binding or engine. Construct
// each workload via CoreWorkload and keep E's live keys in a standard set.
#include <cassert>
#include <cstring>
#include <fstream>
#include <iostream>
#include <set>
#include <string>
#include <vector>

#include "core/core_workload.h"

using ycsbc::CoreWorkload;
using Values = std::vector<ycsbc::DB::KVPair>;
using std::string;
constexpr uint64_t offset = 1469598103934665603ULL, prime = 1099511628211ULL;

uint64_t id(const string& key) {
  uint64_t n;
  assert(key.size() == 32);
  std::memcpy(&n, key.data() + 8, 8);
  return n;
}

int main(int argc, char** argv) {
  if (argc != 7) return 1;
  const auto n = std::stoull(argv[2]), load = std::stoull(argv[3]);
  const auto request = std::stoull(argv[4]), ops = std::stoull(argv[5]);
  const char workload = argv[6][0];
  std::ifstream spec(argv[1]);
  utils::Properties p;
  if (!spec || !p.Load(spec)) return 1;
  p.SetProperty("recordcount", argv[2]);
  p.SetProperty("operationcount", argv[5]);
  p.SetProperty("fieldcount", "1");
  p.SetProperty("fieldlength", "80");
  p.SetProperty("keylength", "32");
  p.SetProperty("insertorder", "hashed");
  std::vector<char> fields;
  std::set<string> keys;
  uint64_t digest = offset, oracle = offset;
  utils::Seed(load);
  CoreWorkload init;
  init.Init(p);
  for (uint64_t i = 0; i < n; ++i) {
    auto key = init.NextSequenceKey();
    assert(id(key) == i);
    for (uint8_t c : key) oracle = (oracle ^ c) * prime;
    Values v;
    init.BuildValues(v);
    fields.push_back(v.at(0).second.at(0));
    oracle = (oracle ^ fields.back()) * prime;
    if (workload == 'E') keys.insert(key);
  }
  p.SetProperty("insertstart", argv[2]);
  utils::Seed(request * 65537);
  CoreWorkload w;
  w.Init(p);
  uint64_t reads = 0, scans = 0, inserts = 0, rmws = 0, rows = 0,
           requested = 0, latest = 0, new_reads = 0;
  auto emit = [&](uint64_t code, uint64_t k, uint64_t detail = 0) {
    digest = prime * (digest ^ (k * 65536 + code * 256 + detail));
  };
  for (uint64_t i = 0; i < ops; ++i) {
    auto op = w.NextOperation();
    if (op == ycsbc::INSERT) {
      Values v;
      w.BuildValues(v);
      uint64_t k;
      auto key = w.NextTransactionInsertKey(&k);
      assert(k == fields.size() && k == id(key));
      fields.push_back(v[0].second.at(0));
      if (workload == 'E') keys.insert(key);
      w.RecordInsertedKey(k);
      emit(1, k, fields.back());
      ++inserts;
      continue;
    }
    auto key = w.NextTransactionKey();
    auto k = id(key);
    assert(k < fields.size());
    if (op == ycsbc::SCAN) {
      auto len = w.NextScanLength();
      auto it = keys.find(key);
      assert(it != keys.end());
      for (size_t j = 0; j < len && it != keys.end(); ++j, ++it) ++rows;
      requested += len;
      emit(4, k, len);
      ++scans;
      continue;
    }
    latest += (k + 1 == fields.size());
    new_reads += k >= n;
    emit(2, k);
    if (op == ycsbc::READMODIFYWRITE) {
      Values v;
      w.BuildUpdate(v);
      fields.at(k) = v[0].second.at(0);
      emit(3, k, fields[k]);
      ++rmws;
    } else {
      assert(op == ycsbc::READ);
      ++reads;
    }
  }
  uint64_t final_hash = offset;
  for (uint8_t c : fields) final_hash = (final_hash ^ c) * prime;
  std::cout << "oracle=" << oracle << " reads=" << reads << " scans=" << scans
            << " inserts=" << inserts << " rmws=" << rmws << " rows=" << rows
            << " requested=" << requested << " latest=" << latest
            << " new_reads=" << new_reads << " digest=" << digest
            << " final_hash=" << final_hash << "\n";
}
