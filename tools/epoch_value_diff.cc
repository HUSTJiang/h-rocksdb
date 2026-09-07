// Cross-engine value differential: an epoch DB and a leveling DB built from
// the same write sequence must return identical status AND value for every
// key. Leveling (stock LSM) is the reference oracle. Any status or value
// mismatch (stale version, false negative, resurrected delete) fails loudly.
// Usage: epoch_value_diff <epoch_db> <level_db> <keys_hex_file> [threads]
//
// The keys file holds one hex-encoded full user key per line (as produced by
// `sst_dump --command=scan --output_hex | grep -oE "^'[0-9a-fA-F]+'"`).

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT

namespace {

uint8_t HexVal(char c) {
  if (c >= '0' && c <= '9') return static_cast<uint8_t>(c - '0');
  if (c >= 'a' && c <= 'f') return static_cast<uint8_t>(c - 'a' + 10);
  if (c >= 'A' && c <= 'F') return static_cast<uint8_t>(c - 'A' + 10);
  return 0;
}

bool UnhexLine(const std::string& line, std::string* out) {
  if (line.size() < 2 || (line.size() & 1) != 0) return false;
  out->resize(line.size() / 2);
  for (size_t i = 0; i < out->size(); ++i) {
    char a = line[2 * i], b = line[2 * i + 1];
    if (!isxdigit(a) || !isxdigit(b)) return false;
    (*out)[i] = static_cast<char>((HexVal(a) << 4) | HexVal(b));
  }
  return true;
}

Options EpochOptions() {
  Options o;
  o.create_if_missing = false;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 4194304;
  o.target_file_size_base = 4194304;
  o.epoch_slab_options.enable_epoch_system = true;
  o.epoch_slab_options.enable_epoch_slab = true;
  o.epoch_slab_options.fanout = 4;
  o.epoch_slab_options.non_bottom_stages = 2;
  o.epoch_slab_options.max_pending_groups = 400000000;
  o.epoch_slab_options.slab_memory_capacity_bytes = 0;
  o.epoch_slab_options.route_capacity_limit = 0;
  o.epoch_slab_options.route_initial_capacity = 524288;
  o.epoch_slab_options.route_target_load_factor_pct = 90;
  o.epoch_slab_options.enable_epoch_prestage_buffer = true;
  o.epoch_slab_options.prestage_cuckoo_initial_capacity = 262144;
  o.epoch_slab_options.target_file_size = 4194304;
  o.epoch_slab_options.slab_align_tags = true;
  return o;
}

Options LevelOptions() {
  Options o;
  o.create_if_missing = false;
  o.disable_auto_compactions = true;
  o.write_buffer_size = 4194304;
  o.target_file_size_base = 4194304;
  o.epoch_slab_options.enable_epoch_system = false;
  o.epoch_slab_options.enable_epoch_slab = false;
  return o;
}

void Worker(DB* epoch_db, DB* level_db, const std::vector<std::string>& keys,
            size_t begin, size_t end, std::atomic<uint64_t>* matched,
            std::atomic<uint64_t>* status_mismatch,
            std::atomic<uint64_t>* value_mismatch,
            std::atomic<uint64_t>* errors, std::mutex* print_mu,
            int* printed) {
  constexpr size_t kBatch = 256;
  std::vector<Slice> batch;
  std::vector<std::string> evals, lvals;
  std::vector<Status> es, ls;
  batch.reserve(kBatch);
  for (size_t base = begin; base < end;) {
    const size_t n = std::min(kBatch, end - base);
    batch.clear();
    for (size_t i = 0; i < n; ++i) batch.emplace_back(keys[base + i]);
    evals.clear();
    lvals.clear();
    ReadOptions ro;
    es = epoch_db->MultiGet(ro, batch, &evals);
    ls = level_db->MultiGet(ro, batch, &lvals);
    for (size_t i = 0; i < n; ++i) {
      const bool eok = es[i].ok(), lok = ls[i].ok();
      const bool enot = es[i].IsNotFound(), lnot = ls[i].IsNotFound();
      if ((eok != lok) || (enot != lnot) || (!eok && !enot) ||
          (!lok && !lnot)) {
        status_mismatch->fetch_add(1);
        std::lock_guard<std::mutex> lk(*print_mu);
        if (*printed < 10) {
          ++(*printed);
          fprintf(stderr, "STATUS_MISMATCH key_idx=%zu epoch=%s level=%s\n",
                  base + i, es[i].ToString().c_str(), ls[i].ToString().c_str());
        }
        continue;
      }
      if (!eok) {  // both NotFound
        matched->fetch_add(1);
        continue;
      }
      if (evals[i].size() != lvals[i].size() ||
          memcmp(evals[i].data(), lvals[i].data(), evals[i].size()) != 0) {
        value_mismatch->fetch_add(1);
        std::lock_guard<std::mutex> lk(*print_mu);
        if (*printed < 10) {
          ++(*printed);
          std::string eh, lh;
          for (size_t b = 0; b < std::min<size_t>(8, evals[i].size()); ++b) {
            char tmp[4];
            snprintf(tmp, sizeof(tmp), "%02x",
                     static_cast<unsigned char>(evals[i][b]));
            eh += tmp;
          }
          for (size_t b = 0; b < std::min<size_t>(8, lvals[i].size()); ++b) {
            char tmp[4];
            snprintf(tmp, sizeof(tmp), "%02x",
                     static_cast<unsigned char>(lvals[i][b]));
            lh += tmp;
          }
          std::string kh;
          for (size_t b = 0; b < std::min<size_t>(8, batch[i].size()); ++b) {
            char tmp[4];
            snprintf(tmp, sizeof(tmp), "%02x",
                     static_cast<unsigned char>(batch[i][b]));
            kh += tmp;
          }
          fprintf(stderr,
                  "VALUE_MISMATCH key_idx=%zu key8=%s esize=%zu lsize=%zu "
                  "e8=%s l8=%s\n",
                  base + i, kh.c_str(), evals[i].size(), lvals[i].size(),
                  eh.c_str(), lh.c_str());
        }
        continue;
      }
      matched->fetch_add(1);
    }
    base += n;
    if ((base - begin) % 500000 == 0) {
      fprintf(stderr, "worker progress=%zu/%zu\n", base - begin, end - begin);
    }
  }
  (void)errors;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 4) {
    fprintf(stderr, "usage: %s <epoch_db> <level_db> <keys_hex> [threads]\n",
            argv[0]);
    return 2;
  }
  const std::string epoch_path = argv[1];
  const std::string level_path = argv[2];
  const std::string keys_path = argv[3];
  const int threads = argc > 4 ? atoi(argv[4]) : 8;

  std::vector<std::string> keys;
  {
    std::ifstream in(keys_path);
    if (!in) {
      fprintf(stderr, "cannot open keys file %s\n", keys_path.c_str());
      return 2;
    }
    std::string line, bin;
    keys.reserve(6000000);
    while (std::getline(in, line)) {
      if (!line.empty() && line.back() == '\r') line.pop_back();
      if (line.empty()) continue;
      if (!UnhexLine(line, &bin)) {
        fprintf(stderr, "bad hex line %zu\n", keys.size());
        return 2;
      }
      keys.push_back(std::move(bin));
    }
  }
  fprintf(stderr, "loaded %zu keys\n", keys.size());
  if (keys.empty()) return 2;

  Options eo = EpochOptions();
  Options lo = LevelOptions();
  DB* eraw = nullptr;
  Status s = DB::Open(eo, epoch_path, &eraw);
  if (!s.ok()) {
    fprintf(stderr, "open epoch db failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> epoch_db(eraw);
  DB* lraw = nullptr;
  s = DB::Open(lo, level_path, &lraw);
  if (!s.ok()) {
    fprintf(stderr, "open level db failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> level_db(lraw);

  std::atomic<uint64_t> matched{0}, status_mismatch{0}, value_mismatch{0},
      errors{0};
  std::mutex print_mu;
  int printed = 0;
  std::vector<std::thread> workers;
  const size_t per = (keys.size() + threads - 1) / threads;
  for (int t = 0; t < threads; ++t) {
    const size_t begin = per * static_cast<size_t>(t);
    const size_t end = std::min(begin + per, keys.size());
    if (begin >= end) break;
    workers.emplace_back(Worker, epoch_db.get(), level_db.get(),
                         std::cref(keys), begin, end, &matched,
                         &status_mismatch, &value_mismatch, &errors, &print_mu,
                         &printed);
  }
  for (auto& th : workers) th.join();
  fprintf(stderr,
          "DIFF_DONE keys=%zu matched=%llu status_mismatch=%llu "
          "value_mismatch=%llu\n",
          keys.size(), static_cast<unsigned long long>(matched.load()),
          static_cast<unsigned long long>(status_mismatch.load()),
          static_cast<unsigned long long>(value_mismatch.load()));
  epoch_db->Close();
  level_db->Close();
  return (status_mismatch.load() + value_mismatch.load()) == 0 ? 0 : 1;
}
