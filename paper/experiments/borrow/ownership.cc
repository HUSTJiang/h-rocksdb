// Small standalone correctness test. Only create and access a fresh DB.
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/route_read_table.h"

using namespace ROCKSDB_NAMESPACE;
static void require(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}
static void ok(Status status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}
static std::string key(int id) {
  char bytes[33];
  std::snprintf(bytes, sizeof bytes, "%032d", id);
  return std::string(bytes);
}
static std::string value(int id, bool changed) {
  return std::string(80, char((changed ? 'A' : 'a') + id % 26));
}
int main(int argc, char** argv) {
  require(argc == 3 && (std::string(argv[1]) == "mmap" || std::string(argv[1]) == "buffered"),
          "MODE DB_PATH");
  const std::string path = argv[2];
  require(!std::filesystem::exists(path), "fresh DB required");
  Options options;
  options.compression = kNoCompression;
  options.allow_mmap_reads = std::string(argv[1]) == "mmap";
  options.create_if_missing = options.create_missing_column_families = true;
  options.error_if_exists = true;
  options.max_open_files = -1;
  options.write_buffer_size = options.target_file_size_base = 4U << 20;
  ColumnFamilyOptions empty(options);
  options.epoch_slab_options.enable_epoch_system = true;
  options.epoch_slab_options.fanout = 4;
  options.epoch_slab_options.non_bottom_stages = 3;
  options.epoch_slab_options.target_file_size = 4U << 20;
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = 1000000;
  options.level0_slowdown_writes_trigger = 1000000;
  options.level0_stop_writes_trigger = 1000000;
  RouteReadTableOptions table;
  table.block_size = 4096;
  table.hash_keys = {31, 47, 59, 71};
  options.table_factory.reset(NewRouteReadTableFactory(table, 4));
  PinnableSlice saved;
  constexpr int n = 4096;
  for (int pass = 0; pass < 3; ++pass) {
    if (pass == 2) {
      // The test owns this newly created DB exclusively. Damage only one
      // DATA byte in its closed, second-flush file for the negative test.
      std::filesystem::path newest;
      for (const auto& entry : std::filesystem::directory_iterator(path))
        if (entry.path().extension() == ".sst" && entry.path() > newest)
          newest = entry.path();
      require(!newest.empty() && !std::filesystem::is_symlink(newest) &&
                  std::filesystem::hard_link_count(newest) == 1,
              "fixture must use private SST files");
      std::fstream file(newest, std::ios::in | std::ios::out | std::ios::binary);
      file.seekg(56);
      const int original = file.get();
      require(file.good() && original != EOF, "missing test frame");
      file.seekp(56);
      file.put(char(original ^ 1));
      file.close();
      require(file.good(), "fault injection failed");
    }
    DB* raw = nullptr;
    std::vector<ColumnFamilyHandle*> handles;
    ok(DB::Open(options, path, {{kDefaultColumnFamilyName, empty}, {"index", ColumnFamilyOptions(options)}},
                &handles, &raw));
    std::unique_ptr<DB> db(raw);
    auto* cf = handles.at(1);
    if (!pass) {
      FlushOptions flush;
      flush.wait = true;
      for (int i = 0; i < n; ++i) ok(db->Put({}, cf, key(i), value(i, false)));
      ok(db->Flush(flush, cf));
      ReadOptions past;
      past.snapshot = db->GetSnapshot();
      require(past.snapshot != nullptr, "snapshot");
      for (int i = 0; i < n; ++i) {
        if (i % 7 == 0) ok(db->Delete({}, cf, key(i)));
        else if (i % 3 == 0) ok(db->Put({}, cf, key(i), value(i, true)));
      }
      ok(db->Flush(flush, cf));
      for (int i = 0; i < n; ++i) {
        PinnableSlice out;
        ok(db->Get(past, cf, key(i), &out));
        require(out.ToString() == value(i, false), "incorrect snapshot value");
      }
      db->ReleaseSnapshot(past.snapshot);
      ok(db->Get({}, cf, key(3), &saved));
    }
    if (pass == 2) {
      PinnableSlice out;
      const auto s = db->Get({}, cf, key(3), &out);
      require(s.IsCorruption() && s.ToString().find("Route SST frame checksum") != std::string::npos,
              "corrupted frame was not rejected by CRC");
    }
    for (int i = 0; pass < 2 && i < 2 * n; ++i) {
      PinnableSlice out;
      auto status = db->Get({}, cf, key(i), &out);
      if (i >= n || i % 7 == 0) require(status.IsNotFound(), "unexpected value");
      else {
        ok(status);
        require(out.ToString() == value(i, i % 3 == 0), "incorrect latest value");
      }
    }
    for (auto* h : handles) ok(db->DestroyColumnFamilyHandle(h));
    db.reset();
    require(saved.ToString() == value(3, true), "borrowed data escaped DB close");
    options.error_if_exists = options.create_if_missing = options.create_missing_column_families = false;
  }
  std::printf("%s passed 4096 snapshot reads, 16384 latest reads, retained value after close and reopen, and CRC rejection\n", argv[1]);
}
