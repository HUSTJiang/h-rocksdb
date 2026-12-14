// Non-timed validation with the release memtable object. The DBTestBase
// fixtures in db/db_memtable_test.cc additionally exercise the debug build.
#include "db/memtable_bloom.h"
#include "rocksdb/db.h"
#include "rocksdb/slice_transform.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace rk = ROCKSDB_NAMESPACE;
namespace {
constexpr unsigned kThreads = 4, kRows = 4096;

void Check(bool ok, const char* why) {
  if (!ok) {
    std::fprintf(stderr, "failure: %s\n", why);
    std::abort();
  }
}

void Check(const rk::Status& status) {
  if (!status.ok()) {
    std::fprintf(stderr, "%s\n", status.ToString().c_str());
    std::abort();
  }
}

// Groups of 16 keys share three bytes. Embedded NULs exercise Slice length.
std::string Key(unsigned i) {
  return std::string("k\0", 2) + char(i / 16) + char(i % 16);
}

std::string Value(unsigned i, bool old) {
  return Key(i) + (old ? "-old" : "-new");
}

void Verify(rk::DB* db, const rk::Snapshot* snap) {
  rk::ReadOptions ro;
  ro.snapshot = snap;
  for (unsigned i = 0; i < kRows; ++i) {
    std::string value;
    rk::Status s = db->Get(ro, Key(i), &value);
    if (!snap && i % 7 == 0) {
      Check(s.IsNotFound(), "deleted key");
    } else {
      Check(s);
      Check(value == Value(i, snap != nullptr), "wrong version");
    }
  }
  for (const auto& s : {std::string(), std::string("b"), std::string("xy"),
                        std::string("abc")}) {
    std::string v;
    Check(db->Get(ro, s, &v));
    Check(v == s + "!", "short key");
  }
  std::string v;
  Check(db->Get(ro, "absent", &v).IsNotFound(), "negative");
}

void CheckSeeks(rk::DB* db, const rk::Snapshot* snapshot, bool singleton) {
  rk::ReadOptions ro;
  ro.snapshot = snapshot;
  ro.prefix_same_as_start = true;
  std::unique_ptr<rk::Iterator> it(db->NewIterator(ro));
  for (unsigned i = 0; i < kRows; i += 16) {
    it->Seek(Key(i));
    for (unsigned j = i; j < i + (singleton ? 1 : 16); ++j) {
      Check(it->Valid() && it->key() == Key(j) &&
            it->value() == Value(j, true), "prefix seek");
      it->Next();
    }
    Check(!it->Valid(), "prefix boundary");
    Check(it->status());
  }
}

void Exercise(const std::string& path, bool concurrent, bool whole, unsigned kind) {
  rk::Options options;
  options.create_if_missing = true;
  options.error_if_exists = true;
  options.memtable_whole_key_filtering = whole;
  options.memtable_prefix_bloom_size_ratio = .02;
  options.allow_concurrent_memtable_write = concurrent;
  switch (kind) {
    case 1: options.prefix_extractor.reset(rk::NewNoopTransform()); break;
    case 2: options.prefix_extractor.reset(rk::NewFixedPrefixTransform(3)); break;
    case 3: options.prefix_extractor.reset(rk::NewCappedPrefixTransform(3)); break;
  }
  if (options.prefix_extractor) {
    for (const std::string& key : {std::string(), std::string("x"),
             std::string("ab"), std::string("abc"), Key(1), Key(48)}) {
      std::vector<std::string> values;
      auto* prefix = options.prefix_extractor.get();
      rk::AddMemTableBloomKeys(prefix, whole, key, [&](rk::Slice x) {
        values.push_back(x.ToString());
      });
      std::vector<std::string> expected;
      if (prefix->InDomain(key)) expected.push_back(prefix->Transform(key).ToString());
      if (whole && (expected.empty() || key != expected.back())) expected.push_back(key);
      Check(values == expected, "Bloom insert sequence");
    }
  }
  rk::DB* raw = nullptr;
  Check(rk::DB::Open(options, path, &raw));
  std::unique_ptr<rk::DB> db(raw);
  for (const auto& s : {std::string(), std::string("b"), std::string("xy"),
                        std::string("abc")}) {
    Check(db->Put({}, s, s+"!"));
  }
  for (unsigned i = 0; i < kRows; ++i) Check(db->Put({}, Key(i), Value(i, true)));
  const auto* snap = db->GetSnapshot();
  Check(snap != nullptr, "snapshot");
  std::atomic<unsigned> ready{0};
  std::vector<std::thread> writers;
  for (unsigned t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t] {
      ++ready;
      while (ready < kThreads) std::this_thread::yield();
      for (unsigned i = t; i < kRows; i += kThreads) {
        if (i % 7 == 0) Check(db->Delete({}, Key(i)));
        else Check(db->Put({}, Key(i), Value(i, false)));
      }
    });
  }
  Verify(db.get(), snap);
  for (auto& t : writers) t.join();
  Verify(db.get(), snap);
  Verify(db.get(), nullptr);
  if (kind) CheckSeeks(db.get(), snap, kind == 1);
  Check(db->Flush(rk::FlushOptions()));
  Verify(db.get(), snap);
  Verify(db.get(), nullptr);
  db->ReleaseSnapshot(snap);
  db.reset();
  options.create_if_missing = false;
  options.error_if_exists = false;
  Check(rk::DB::Open(options, path, &raw));
  db.reset(raw);
  Verify(db.get(), nullptr);
  std::printf("concurrent=%d whole=%d transform=%u checks=%u readers=1 writers=%u\n",
              concurrent, whole, kind, (kRows+5)*6, kThreads);
  std::fflush(stdout);
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) return 1;
  for (auto concurrent : {false, true}) {
    for (auto whole : {false, true}) {
      for (unsigned kind = 0; kind < 4; ++kind) {
        Exercise(std::string(argv[1]) + "/" + std::to_string(concurrent) +
                 std::to_string(whole) + std::to_string(kind), concurrent, whole, kind);
      }
    }
  }
}
