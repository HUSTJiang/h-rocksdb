// Probe: overwrite one key with a marker, flush, read back. Tests whether
// the flush-overwrite path heals a stale handle.
// Usage: epoch_overwrite_probe <epoch_db> <hexkey> <marker>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>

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
std::string Unhex(const std::string& h) {
  std::string o(h.size() / 2, '\0');
  for (size_t i = 0; i < o.size(); ++i)
    o[i] = static_cast<char>((HexVal(h[2 * i]) << 4) | HexVal(h[2 * i + 1]));
  return o;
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
void PrintGet(DB* db, const std::string& key, const char* tag) {
  std::string v;
  Status s = db->Get(ReadOptions(), Slice(key), &v);
  fprintf(stderr, "%s status=%s vsize=%zu v8=", tag, s.ToString().c_str(),
          v.size());
  for (size_t i = 0; i < std::min<size_t>(8, v.size()); ++i)
    fprintf(stderr, "%02x", (unsigned char)v[i]);
  fprintf(stderr, "\n");
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 4) {
    fprintf(stderr, "usage: %s <epoch_db> <hexkey> <marker>\n", argv[0]);
    return 2;
  }
  DB* raw = nullptr;
  Status s = DB::Open(EpochOptions(), argv[1], &raw);
  if (!s.ok()) {
    fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<DB> db(raw);
  const std::string key = Unhex(argv[2]);
  PrintGet(db.get(), key, "before");
  if (argc < 4 || std::string(argv[3]) == "-") {
    db->Close();
    return 0;
  }
  std::string marker = argv[3];
  marker.resize(24, 'M');
  s = db->Put(WriteOptions(), Slice(key), Slice(marker));
  fprintf(stderr, "put status=%s\n", s.ToString().c_str());
  PrintGet(db.get(), key, "after_put");
  FlushOptions fo;
  fo.wait = true;
  s = db->Flush(fo);
  fprintf(stderr, "flush status=%s\n", s.ToString().c_str());
  PrintGet(db.get(), key, "after_flush");
  db->Close();
  return 0;
}
