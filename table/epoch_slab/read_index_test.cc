// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
// Licensed under the Apache 2.0 License (see LICENSE.Apache).
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <random>
#include <set>
#include <thread>
#ifdef OS_LINUX
#include <dirent.h>
#include <unistd.h>
#endif

#include "db/db_impl/db_impl.h"
#include "db/pinned_iterators_manager.h"
#include "db/read_callback.h"
#include "db/version_edit.h"
#include "file/random_access_file_reader.h"
#include "file/writable_file_writer.h"
#include "monitoring/histogram.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/iostats_context.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/rate_limiter.h"
#include "rocksdb/route_read_table.h"
#include "rocksdb/utilities/backup_engine.h"
#include "table/block_based/block.h"
#include "table/block_based/block_builder.h"
#include "table/epoch_slab/read_amq.h"
#include "table/epoch_slab/read_capsule.h"
#include "table/epoch_slab/read_hash_protocol.h"
#include "table/epoch_slab/read_head_directory.h"
#include "table/epoch_slab/read_source_projection.h"
#include "table/epoch_slab/read_table.h"
#include "table/sst_file_dumper.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {
std::string Key(uint64_t value);

class WrapperReadFile final : public FSRandomAccessFile {
 public:
  enum class Mode { kScratch, kExternal, kShort, kErrorWithBytes, kErrorNoResult };
  explicit WrapperReadFile(Mode mode) : mode_(mode) {}
  IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                Slice* result, char* scratch, IODebugContext*) const override {
    ++calls;
    EXPECT_EQ(IOType::kData, options.type);
    if (mode_ == Mode::kErrorNoResult) return IOStatus::IOError("read failed");
    size_t size = std::min(n, data.size() - static_cast<size_t>(offset));
    if (mode_ == Mode::kShort || mode_ == Mode::kErrorWithBytes)
      size = std::min(size, size_t{2});
    if (mode_ == Mode::kExternal) *result = Slice(data.data() + offset, size);
    else {
      memcpy(scratch, data.data() + offset, size);
      *result = Slice(scratch, size);
    }
    if (mode_ == Mode::kErrorWithBytes) return IOStatus::IOError("partial read failed");
    return IOStatus::OK();
  }
  mutable unsigned calls = 0;
  const std::string data = "abcdefghijklmnop";
 private:
  Mode mode_;
};

class WrapperReadListener final : public EventListener {
 public:
  bool ShouldBeNotifiedOnFileIO() override { return true; }
  void OnFileReadFinish(const FileOperationInfo& info) override {
    ++reads;
    lengths.push_back(info.length);
    offsets.push_back(info.offset);
    statuses.push_back(info.status.ok());
  }
  void OnIOError(const IOErrorInfo& info) override {
    ++errors;
    error_length = info.length;
    EXPECT_TRUE(info.io_status.IsIOError());
  }
  unsigned reads = 0, errors = 0;
  size_t error_length = 0;
  std::vector<size_t> lengths;
  std::vector<uint64_t> offsets;
  std::vector<bool> statuses;
};

class WrapperReadLimiter final : public RateLimiter {
 public:
  WrapperReadLimiter() : RateLimiter(Mode::kReadsOnly) {}
  void SetBytesPerSecond(int64_t) override {}
  size_t RequestToken(size_t bytes, size_t, Env::IOPriority,
                      Statistics*, OpType) override {
    ++requests;
    const size_t allowed = std::min(bytes, size_t{3});
    charged += allowed;
    return allowed;
  }
  int64_t GetSingleBurstBytes() const override { return 3; }
  int64_t GetTotalBytesThrough(Env::IOPriority) const override { return charged; }
  int64_t GetTotalRequests(Env::IOPriority) const override { return requests; }
  int64_t GetBytesPerSecond() const override { return 1000000; }
  unsigned requests = 0;
  int64_t charged = 0;
};

TEST(ReadIOWrapperTest, BufferedResultsListenersStatsAndErrorNormalization) {
  using Mode = WrapperReadFile::Mode;
  for (auto mode : {Mode::kScratch, Mode::kExternal, Mode::kShort,
                    Mode::kErrorWithBytes, Mode::kErrorNoResult}) {
    SCOPED_TRACE(static_cast<int>(mode));
    auto file = std::make_unique<WrapperReadFile>(mode);
    auto* raw = file.get();
    auto stats = CreateDBStatistics();
    auto listener = std::make_shared<WrapperReadListener>();
    HistogramImpl histogram;
    RandomAccessFileReader reader(std::move(file), "wrapper-test",
        SystemClock::Default().get(), nullptr, stats.get(), SST_READ_MICROS,
        &histogram, nullptr, {listener}, Temperature::kHot, true);
    IOOptions options;
    options.type = IOType::kData;
    char scratch[16] = {};
    Slice result("old-result");
    const auto previous = GetPerfLevel();
    SetPerfLevel(PerfLevel::kEnableTimeAndCPUTimeExceptForMutex);
    get_iostats_context()->Reset();
    const IOStatus status = reader.Read(options, 2, 5, &result, scratch,
                                       nullptr, Env::IO_LOW);
    EXPECT_EQ(PerfLevel::kEnableTimeAndCPUTimeExceptForMutex, GetPerfLevel());
    SetPerfLevel(previous);
    const bool error = mode == Mode::kErrorWithBytes || mode == Mode::kErrorNoResult;
    const size_t returned = error ? 0 : mode == Mode::kShort ? 2 : 5;
    EXPECT_EQ(!error, status.ok());
    EXPECT_EQ(returned, result.size());
    if (!error) {
      EXPECT_EQ(raw->data.substr(2, returned), result.ToString());
    }
    if (mode == Mode::kExternal) {
      EXPECT_EQ(raw->data.data() + 2, result.data());
    }
    EXPECT_EQ(1U, raw->calls);
    EXPECT_EQ(1U, listener->reads);
    EXPECT_EQ(error ? 1U : 0U, listener->errors);
    const size_t notification_bytes = mode == Mode::kErrorNoResult ? 0 :
        (mode == Mode::kShort || mode == Mode::kErrorWithBytes) ? 2 : 5;
    EXPECT_EQ(notification_bytes, listener->lengths[0]);
    EXPECT_EQ(2U, listener->offsets[0]);
    EXPECT_EQ(!error, listener->statuses[0]);
    if (error) {
      EXPECT_EQ(notification_bytes, listener->error_length);
    }
    EXPECT_EQ(returned, stats->getTickerCount(LAST_LEVEL_READ_BYTES));
    EXPECT_EQ(returned, stats->getTickerCount(HOT_FILE_READ_BYTES));
    EXPECT_EQ(1U, stats->getTickerCount(LAST_LEVEL_READ_COUNT));
    EXPECT_EQ(1U, stats->getTickerCount(HOT_FILE_READ_COUNT));
    EXPECT_EQ(returned, get_iostats_context()->bytes_read);
    HistogramData h;
    histogram.Data(&h);
    EXPECT_EQ(1U, h.count);
    ASSERT_OK(reader.Read(options, 0, 0, &result, scratch, nullptr, Env::IO_TOTAL));
    EXPECT_TRUE(result.empty());
    EXPECT_EQ(nullptr, result.data());
    EXPECT_EQ(1U, raw->calls);
    EXPECT_EQ(1U, listener->reads);
  }
}

TEST(ReadIOWrapperTest, BufferedLimiterStillSplitsAndBypassDoesNotCharge) {
  auto file = std::make_unique<WrapperReadFile>(WrapperReadFile::Mode::kScratch);
  auto* raw = file.get();
  WrapperReadLimiter limiter;
  auto listener = std::make_shared<WrapperReadListener>();
  RandomAccessFileReader reader(std::move(file), "limiter-test",
      SystemClock::Default().get(), nullptr, nullptr, 0, nullptr, &limiter, {listener});
  IOOptions options;
  options.type = IOType::kData;
  char scratch[16] = {};
  Slice result;
  ASSERT_OK(reader.Read(options, 1, 7, &result, scratch, nullptr, Env::IO_LOW));
  EXPECT_EQ("bcdefgh", result.ToString());
  EXPECT_EQ(3U, raw->calls);
  EXPECT_EQ(3U, limiter.requests);
  EXPECT_EQ(7, limiter.charged);
  EXPECT_EQ((std::vector<size_t>{3, 3, 1}), listener->lengths);
  EXPECT_EQ((std::vector<uint64_t>{1, 4, 7}), listener->offsets);
  ASSERT_OK(reader.Read(options, 1, 7, &result, scratch, nullptr, Env::IO_TOTAL));
  EXPECT_EQ("bcdefgh", result.ToString());
  EXPECT_EQ(4U, raw->calls);
  EXPECT_EQ(3U, limiter.requests);
  EXPECT_EQ(7, limiter.charged);
}

struct CapsuleEvidence {
  ReadCapsuleBinding binding;
  std::string bytes;
  ReadCapsuleView view;
  CapsuleEvidence(uint64_t file, const std::vector<uint32_t>& identities,
                  bool points_complete = true, bool ranges_complete = true) {
    binding.file_number = file;
    binding.hash_protocol_generation = 3;
    binding.projection_scopes = binding.coverage_count = 1;
    binding.point_complete = points_complete;
    binding.range_complete = ranges_complete;
    ReadCapsuleBuilder builder(1);
    for (uint32_t identity : identities) {
      const Status status = builder.Add(0, identity);
      EXPECT_OK(status);
    }
    EXPECT_OK(builder.Finish(binding, &bytes));
    EXPECT_OK(view.Decode(bytes, binding));
  }
  ReadSourceProjectionEditor::Evidence evidence() const {
    return {binding.file_number, &view, binding.coverage_begin, binding.coverage_count};
  }
};

TEST(ReadProjectionTest, ReflectionPackedEnumerationAndCapacityMigration) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadPackedClasses::Options options;
  options.half_buckets = 127;
  options.handle_bits = 8;
  options.bucket_salt = 19;
  ReadClassSpec spec{37, 12};
  ReadPackedClasses original;
  ASSERT_OK(original.Initialize(spec, options, arena));
  // Includes tag zero and the aux=P-1 reflection fixed point.
  std::set<uint32_t> classes;
  for (uint32_t c = 0; c < 220; ++c) {
    classes.insert(c);
    ASSERT_TRUE(original.Put(c, c % 250 + 2));
  }
  for (uint32_t c = 0; c < spec.universe(); ++c) {
    uint32_t a, b;
    original.CandidateBuckets(c, &a, &b);
    ASSERT_EQ(c, original.DecodeClass(a, c / options.half_buckets));
    ASSERT_EQ(c, original.DecodeClass(b, c / options.half_buckets));
    if (c % options.half_buckets == options.half_buckets - 1) {
      ASSERT_EQ(a, b);
    }
  }
  std::set<uint32_t> enumerated;
  original.Visit([&](const ReadPackedClasses::Entry& entry) {
    ASSERT_EQ(entry.class_id % 250 + 2, entry.handle);
    ASSERT_TRUE(enumerated.insert(entry.class_id).second);
  });
  ASSERT_EQ(classes, enumerated);
  for (uint32_t half : {251U, 83U, 127U}) {
    auto geometry = options;
    geometry.half_buckets = half;
    geometry.bucket_salt = half;
    ReadPackedClasses migrated;
    ASSERT_OK(original.Resize(geometry, &migrated));
    ASSERT_TRUE(migrated.available());
    for (uint32_t c : classes) {
      ASSERT_EQ(c % 250 + 2, migrated.Owner(c));
      ASSERT_EQ(ReadPackedClasses::ProbeKind::kFound, migrated.Lookup(c).kind);
    }
  }
  auto pinned = original;
  const auto before = arena->live_bytes();
  ASSERT_TRUE(original.Put(7, 201));
  ASSERT_EQ(9U, pinned.Owner(7));
  ASSERT_EQ(201U, original.Owner(7));
  ASSERT_GT(arena->live_bytes(), before);
  ASSERT_GE(arena->peak_bytes(), arena->live_bytes());
}

TEST(ReadProjectionTest, PackedWordUpdatesAcrossChunksPreservePinnedImage) {
  // Exercise packed slots crossing byte, word and 1024-byte COW boundaries,
  // including 64-bit slots and short final chunks. Check untouched neighbours
  // and the pinned image after updates, rather than merely reading back writes.
  std::mt19937 random(917);
  for (uint8_t class_bits : {uint8_t{8}, uint8_t{22}, uint8_t{32}}) {
    for (uint8_t handle_bits : {uint8_t{2}, uint8_t{9}, uint8_t{32}}) {
      auto arena = std::make_shared<ReadProjectionArena>();
      ReadPackedClasses::Options options;
      options.half_buckets = class_bits == 8 ? 73 : 257;
      options.handle_bits = handle_bits;
      options.bucket_salt = 915;
      ReadClassSpec spec{73, class_bits};
      ReadPackedClasses core;
      ASSERT_OK(core.Initialize(spec, options, arena));
      std::set<uint32_t> classes;
      const size_t count = class_bits == 8 ? 180 : 700;
      while (classes.size() < count) {
        const uint32_t c = random() & static_cast<uint32_t>(spec.universe() - 1);
        if (classes.insert(c).second) {
          ASSERT_TRUE(core.Put(c, 2));
        }
      }
      ASSERT_FALSE(core.has_dirty());
      auto pinned = core;
      const uint32_t replacement = handle_bits == 32 ? UINT32_MAX :
          static_cast<uint32_t>((uint64_t{1} << handle_bits) - 1);
      size_t index = 0;
      for (uint32_t c : classes) {
        if (index++ % 3 == 0) {
          ASSERT_TRUE(core.Put(c, replacement));
        }
      }
      index = 0;
      for (uint32_t c : classes) {
        ASSERT_EQ(2U, pinned.Owner(c));
        ASSERT_EQ(2U, pinned.Lookup(c).handle);
        const uint32_t expected = index++ % 3 == 0 ? replacement : 2;
        ASSERT_EQ(expected, core.Owner(c));
        ASSERT_EQ(expected, core.Lookup(c).handle);
      }
      size_t enumerated = 0;
      core.Visit([&](const ReadPackedClasses::Entry& entry) {
        ASSERT_TRUE(classes.count(entry.class_id));
        ASSERT_EQ(core.Owner(entry.class_id), entry.handle);
        ++enumerated;
      });
      ASSERT_EQ(count, enumerated);
      for (size_t i = 0; i < 100; ++i) {
        const uint32_t c = random() & static_cast<uint32_t>(spec.universe() - 1);
        if (!classes.count(c)) {
          ASSERT_EQ(ReadPackedClasses::ProbeKind::kAbsent, core.Lookup(c).kind);
        }
      }
    }
  }
  for (uint32_t half : {1U, 2U, 3U}) {
    // 64-bit and 63-bit slots, including the >64-bit shifted read path and
    // the short final chunk. No more than half the physical slots are used.
    auto arena = std::make_shared<ReadProjectionArena>();
    ReadPackedClasses::Options options;
    options.half_buckets = half;
    options.handle_bits = 32;
    options.bucket_salt = 819;
    ReadPackedClasses core;
    ASSERT_OK(core.Initialize({0, 32}, options, arena));
    std::set<uint32_t> classes;
    while (classes.size() < 4 * half) {
      const uint32_t c = random();
      if (classes.insert(c).second) {
        ASSERT_TRUE(core.Put(c, 2));
      }
    }
    ASSERT_FALSE(core.has_dirty());
    auto pinned = core;
    for (uint32_t c : classes) ASSERT_TRUE(core.Put(c, UINT32_MAX));
    for (uint32_t c : classes) {
      ASSERT_EQ(2U, pinned.Lookup(c).handle);
      ASSERT_EQ(UINT32_MAX, core.Lookup(c).handle);
      // Insert-if-absent must retain the established newest-first owner.
      ASSERT_TRUE(core.Put(c, 3, false));
      ASSERT_EQ(UINT32_MAX, core.Owner(c));
    }
  }
}

TEST(ReadProjectionTest, DirtyOverflowResizeNeverClaimsMissing) {
  auto arena = std::make_shared<ReadProjectionArena>();
  {
    ReadPackedClasses core;
    ReadPackedClasses::Options options;
    options.half_buckets = 2;
    options.handle_bits = 8;
    options.relocation_limit = 4;
    options.stash_limit = 0;
    ASSERT_OK(core.Initialize({0, 10}, options, arena));
    for (uint32_t c = 0; c < 700; ++c) core.Put(c, c % 250 + 2);
    ASSERT_TRUE(core.has_dirty());
    for (uint32_t c = 0; c < 700; ++c)
      ASSERT_NE(ReadPackedClasses::ProbeKind::kAbsent, core.Lookup(c).kind);
    auto widened = options;
    widened.handle_bits = 9;
    ReadPackedClasses same_geometry;
    ASSERT_OK(core.Resize(widened, &same_geometry));
    for (uint32_t c = 0; c < 700; ++c)
      ASSERT_NE(ReadPackedClasses::ProbeKind::kAbsent,
                same_geometry.Lookup(c).kind);
    options.half_buckets = 200;
    ReadPackedClasses changed;
    ASSERT_OK(core.Resize(options, &changed));
    ASSERT_FALSE(changed.available());
    for (uint32_t c = 0; c < 700; ++c)
      ASSERT_EQ(ReadPackedClasses::ProbeKind::kUnavailable,
                changed.Lookup(c).kind);
  }
  ASSERT_EQ(0U, arena->live_bytes());
}

TEST(ReadProjectionTest, ConditionalRemapPreservesOtherOwnersStashAndPinnedCore) {
  for (uint8_t width : {3, 8, 32}) {
    auto arena = std::make_shared<ReadProjectionArena>();
    ReadPackedClasses::Options options;
    options.half_buckets = 2;
    options.handle_bits = width;
    options.relocation_limit = 4;
    options.stash_limit = 8;
    ReadPackedClasses core;
    ASSERT_OK(core.Initialize({0, 10}, options, arena));
    for (uint32_t c = 0; c < 700; ++c) core.Put(c, c % 4 + 2);
    std::vector<ReadPackedClasses::Entry> stored;
    core.Visit([&](const auto& entry) { stored.push_back(entry); });
    ASSERT_GT(stored.size(), 16U);  // some owners necessarily live in stash
    auto pinned = core;
    std::vector<uint8_t> accepted(8, 0);
    accepted[2] = accepted[4] = 1;
    const uint64_t entries = core.entries();
    for (const auto& entry : stored) {
      const uint32_t old = core.Remap(entry.class_id, 7, accepted);
      ASSERT_EQ(accepted[entry.handle] ? entry.handle : 0, old);
      ASSERT_EQ(accepted[entry.handle] ? 7U : entry.handle, core.Owner(entry.class_id));
      ASSERT_EQ(entry.handle, pinned.Owner(entry.class_id));
    }
    // Another entering source is not a consumed owner, and neither are
    // markers. No absent class may be inserted by conditional maintenance.
    ASSERT_EQ(0U, core.Remap(900, 7, accepted));
    accepted.assign(8, 0);
    accepted[7] = 1;
    for (const auto& entry : stored) {
      const bool remapped = entry.handle == 2 || entry.handle == 4;
      ASSERT_EQ(remapped ? 7U : 0U, core.Remap(entry.class_id, 1, accepted));
      ASSERT_EQ(remapped ? 1U : entry.handle, core.Owner(entry.class_id));
    }
    ASSERT_EQ(entries, core.entries());
    ASSERT_TRUE(core.has_dirty());
    for (const auto& entry : stored)
      ASSERT_EQ(ReadPackedClasses::ProbeKind::kDirty, core.Lookup(entry.class_id).kind);
  }
}

TEST(ReadProjectionTest, CapsuleFirstSourceOverlayAndConcurrentConditionalRemap) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadClassSpec spec{5, 4};  // aliases deliberately common
  std::vector<uint32_t> aliases;
  for (uint32_t i = 0; aliases.size() < 3; ++i)
    if (spec.ClassOf(i) == spec.ClassOf(0)) aliases.push_back(i);
  CapsuleEvidence first(10, {aliases[0], 100, 101});
  CapsuleEvidence second(20, {aliases[1], 102, 103});
  CapsuleEvidence third(30, {aliases[2], 104});
  ReadPackedClasses::Options geometry;
  geometry.half_buckets = 13;
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, spec, geometry, {0, 3, 1},
                          {first.evidence(), second.evidence(), third.evidence()},
                          arena));
  auto base = editor.Seal();
  for (uint32_t alias : aliases) {
    const auto probe = base->LookupIdentity(alias);
    ASSERT_EQ(ReadSourceProjection::Branch::kProven, probe.branch);
    ASSERT_EQ(10U, probe.file_number);
  }
  CapsuleEvidence flush(40, {aliases[2]});
  editor.Begin(base);
  ASSERT_OK(editor.Flush(0, {flush.evidence()}));
  auto flushed = editor.Seal();
  ASSERT_EQ(40U, flushed->LookupIdentity(aliases[0]).file_number);
  ASSERT_EQ(10U, base->LookupIdentity(aliases[0]).file_number);
  CapsuleEvidence output1(50, {aliases[0], 100, 101});
  CapsuleEvidence output2(60, {aliases[1], 102, 103});
  editor.Begin(flushed);
  ASSERT_OK(editor.Compact(0, {first.evidence(), second.evidence()}, {output1.evidence(), output2.evidence()},
                           {40, 50, 60, 30}));
  auto compacted = editor.Seal();
  // Worker prepared from older inputs must not overwrite the concurrent flush.
  ASSERT_EQ(40U, compacted->LookupIdentity(aliases[0]).file_number);
  ASSERT_EQ(ReadSourceProjection::Branch::kProven,
            compacted->LookupIdentity(aliases[0]).branch);
  for (uint32_t identity = 0; identity < 1000; ++identity) {
    const auto before = flushed->LookupIdentity(identity);
    const auto after = compacted->LookupIdentity(identity);
    if (before.file_number == 10 || before.file_number == 20) {
      ASSERT_EQ(ReadSourceProjection::Branch::kProven, after.branch);
      ASSERT_TRUE(after.file_number == 50 || after.file_number == 60);
    }
  }
  editor.Begin(compacted);
  geometry.half_buckets = 19;
  geometry.handle_bits = compacted->classes().handle_bits();
  ASSERT_OK(editor.Resize(geometry));
  auto resized = editor.Seal();
  for (uint32_t i = 0; i < 1000; ++i) {
    ASSERT_EQ(compacted->LookupIdentity(i).branch, resized->LookupIdentity(i).branch);
    ASSERT_EQ(compacted->LookupIdentity(i).file_number,
              resized->LookupIdentity(i).file_number);
  }
  for (const auto& image : {base, flushed, compacted, resized}) {
    const auto files = image->CanonicalFiles();
    for (uint32_t identity = 0; identity < 1000; ++identity) {
      const auto probe = image->LookupIdentity(identity);
      if (!probe.file_number) continue;
      ASSERT_LT(probe.canonical_position, files.size());
      ASSERT_EQ(probe.file_number, files[probe.canonical_position]);
    }
  }
}

TEST(ReadProjectionTest, SuffixKeepsNewerOwnersAndFirstOutputAliases) {
  using Branch = ReadSourceProjection::Branch;
  ReadClassSpec spec{5, 5};
  std::vector<uint32_t> aliases[4];
  for (uint32_t id = 0; id < 5000; ++id) {
    uint32_t c = spec.ClassOf(id);
    if (c < 4) aliases[c].push_back(id);
  }
  for (const auto& ids : aliases) ASSERT_GE(ids.size(), 3U);
  CapsuleEvidence prefix(10, {aliases[0][0]});
  CapsuleEvidence a(20, {aliases[0][1], aliases[1][0], aliases[2][0]});
  CapsuleEvidence b(30, {aliases[1][1], aliases[2][1], aliases[3][0]});
  CapsuleEvidence flush(40, {aliases[3][1]});
  CapsuleEvidence first(50, {aliases[1][0]});
  CapsuleEvidence second(60, {aliases[1][1]});
  ReadPackedClasses::Options options;
  options.half_buckets = 13;
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, spec, options, {0, 3, 1},
                           {prefix.evidence(), a.evidence(), b.evidence()},
                           std::make_shared<ReadProjectionArena>()));
  auto pinned = editor.Seal();
  editor.Begin(pinned);
  ASSERT_OK(editor.Flush(0, {flush.evidence()}));
  auto latest = editor.Seal();
  editor.Begin(latest);
  // The input vector is unordered. The committed sequence determines the suffix.
  ASSERT_OK(editor.Compact(0, {b.evidence(), a.evidence()},
                           {first.evidence(), second.evidence()},
                           {40, 10, 50, 60}));
  auto now = editor.Seal();
  ASSERT_EQ(3U, now->classes().entries());
  ASSERT_EQ(10U, now->LookupIdentity(aliases[0][1]).file_number);
  ASSERT_EQ(50U, now->LookupIdentity(aliases[1][2]).file_number);
  ASSERT_EQ(Branch::kCleanMiss, now->LookupIdentity(aliases[2][0]).branch);
  ASSERT_EQ(Branch::kCleanMiss, now->LookupIdentity(aliases[2][2]).branch);
  ASSERT_EQ(40U, now->LookupIdentity(aliases[3][0]).file_number);
  ASSERT_EQ(20U, latest->LookupIdentity(aliases[2][1]).file_number);
  ASSERT_EQ(30U, pinned->LookupIdentity(aliases[3][0]).file_number);
  editor.Begin(latest);
  auto incomplete = first.evidence();
  incomplete.capsule = nullptr;
  ASSERT_OK(editor.Compact(0, {a.evidence(), b.evidence()},
                           {incomplete, second.evidence()}, {40, 10, 50, 60}));
  ASSERT_EQ(Branch::kUntrusted,
            editor.Seal()->LookupIdentity(aliases[2][0]).branch);
}

TEST(ReadProjectionTest, SuffixErasesSlotsAndStashOnlyInCleanImages) {
  using Branch = ReadSourceProjection::Branch;
  ReadPackedClasses::Options options;
  // With one bucket pair, all classes have just one candidate bucket.
  options.half_buckets = 1;
  options.stash_limit = 8;
  CapsuleEvidence a(10, {0, 1});
  CapsuleEvidence b(20, {2});
  CapsuleEvidence tail(30, {3, 4, 5, 6, 7, 8, 9, 10, 11});
  for (uint8_t width : {3, 12, 32}) {
    options.handle_bits = width;
    for (bool dirty : {false, true}) {
      options.stash_limit = dirty ? 7 : 8;
      ReadSourceProjectionEditor editor;
      ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                               {a.evidence(), b.evidence(), tail.evidence()},
                               std::make_shared<ReadProjectionArena>()));
      auto base = editor.Seal();
      ASSERT_EQ(dirty, base->classes().has_dirty());
      ASSERT_EQ(dirty ? 11U : 12U, base->classes().entries());
      editor.Begin(base);
      ASSERT_OK(editor.Compact(0, {tail.evidence()}, {}, {10, 20}));
      auto result = editor.Seal();
      ASSERT_EQ(dirty ? 11U : 3U, result->classes().entries());
      for (uint32_t id = 0; id < 12; ++id) {
        auto expected = id < 3 ? Branch::kProven : Branch::kCleanMiss;
        ASSERT_EQ(dirty ? Branch::kDirty : expected,
                  result->LookupIdentity(id).branch);
        ASSERT_EQ(dirty ? Branch::kDirty : Branch::kProven,
                  base->LookupIdentity(id).branch);
      }
      if (dirty) continue;
      editor.Begin(result);
      ASSERT_OK(editor.Flush(0, {tail.evidence()}));
      auto full = editor.Seal();
      ASSERT_EQ(12U, full->classes().entries());
      ASSERT_FALSE(full->classes().has_dirty());
      ASSERT_EQ(30U, full->LookupIdentity(11).file_number);
      ASSERT_EQ(Branch::kCleanMiss, result->LookupIdentity(11).branch);
    }
  }
}

TEST(ReadProjectionTest, UnprovenSuffixCannotEraseAPrecedingAlias) {
  CapsuleEvidence a(10, {1, 2});
  CapsuleEvidence b(20, {1, 3});
  CapsuleEvidence c(30, {4});
  CapsuleEvidence moved(40, {1, 2, 4});
  ReadPackedClasses::Options options;
  options.half_buckets = 17;
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                           {a.evidence(), b.evidence(), c.evidence()},
                           std::make_shared<ReadProjectionArena>()));
  editor.Begin(editor.Seal());
  ASSERT_OK(editor.Compact(0, {a.evidence(), c.evidence()}, {moved.evidence()},
                           {20, 40}));
  auto image = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kHint,
            image->LookupIdentity(1).branch);
  ASSERT_EQ(40U, image->LookupIdentity(1).file_number);
  editor.Begin(image);
  ASSERT_OK(editor.Compact(0, {moved.evidence()}, {}, {20}));
  auto result = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kRetired,
            result->LookupIdentity(1).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kRetired,
            result->LookupIdentity(2).branch);
}

TEST(ReadProjectionTest, RecycledSourceCodesKeepCleanMissesAndPinnedImagesValid) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadSourceProjectionEditor editor;
  ReadPackedClasses::Options geometry;
  geometry.half_buckets = 31;
  auto current = std::make_unique<CapsuleEvidence>(10, std::vector<uint32_t>{0, 1, 2});
  ASSERT_OK(editor.Rebuild(0, {0, 32}, geometry, {0, 3, 1}, {current->evidence()}, arena));
  auto image = editor.Seal();
  auto pinned = image;
  for (uint64_t file = 11; file < 200; ++file) {
    auto output = std::make_unique<CapsuleEvidence>(file, std::vector<uint32_t>{0, 1});
    editor.Begin(image);
    ASSERT_OK(editor.Compact(0, {current->evidence()}, {output->evidence()}, {file}));
    image = editor.Seal();
    ASSERT_LE(image->catalog_slots(), 2U);
    ASSERT_EQ(2U, image->classes().handle_bits());
    ASSERT_EQ(file, image->LookupIdentity(0).file_number);
    ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss, image->LookupIdentity(2).branch);
    ASSERT_EQ(10U, pinned->LookupIdentity(0).file_number);
    ASSERT_EQ(10U, pinned->LookupIdentity(2).file_number);
    current = std::move(output);
  }
}

TEST(ReadProjectionTest, CrossingSourceInvalidatesAuthorityAndRetiredIsNotEmpty) {
  auto arena = std::make_shared<ReadProjectionArena>();
  CapsuleEvidence first(10, {1, 2});
  CapsuleEvidence middle(20, {3, 4});
  CapsuleEvidence last(30, {5, 6});
  CapsuleEvidence output(40, {1, 2, 5});  // tombstone GC removes 6
  ReadPackedClasses::Options options;
  options.half_buckets = 17;
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                          {first.evidence(), middle.evidence(), last.evidence()}, arena));
  auto base = editor.Seal();
  editor.Begin(base);
  ASSERT_OK(editor.Compact(0, {first.evidence(), last.evidence()}, {output.evidence()}, {20, 40}));
  auto moved = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kHint, moved->LookupIdentity(1).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kHint, moved->LookupIdentity(3).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kRetired, moved->LookupIdentity(6).branch);
  // Full evidence rebuilding may discard markers safely.
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1}, {middle.evidence(), output.evidence()}, arena));
  auto rebuilt = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss, rebuilt->LookupIdentity(6).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kProven, rebuilt->LookupIdentity(1).branch);
}

TEST(ReadProjectionTest, FlushFusesWidthAndGeometricCapacityMigration) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadPackedClasses::Options geometry;
  geometry.half_buckets = 17;
  CapsuleEvidence first(10, {1, 2}), second(20, {2, 3});
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, {0, 16}, geometry, {0, 3, 1},
                          {first.evidence()}, arena));
  const auto pinned = editor.Seal();
  editor.Begin(pinned);
  // The new code 3 fits in two bits; grow 17 to 26, not 18.
  ASSERT_OK(editor.Flush(0, {second.evidence()}, 18));
  auto current = editor.Seal();
  ASSERT_EQ(26U, current->classes().options().half_buckets);
  ASSERT_EQ(1U, arena->migration_stats().count);
  ASSERT_EQ(10U, pinned->LookupIdentity(2).file_number);
  ASSERT_EQ(20U, current->LookupIdentity(2).file_number);
  CapsuleEvidence third(30, {3, 4});
  editor.Begin(current);
  // Code 4 needs three bits while capacity also grows. Enumerate only once.
  ASSERT_OK(editor.Flush(0, {third.evidence()}, 27));
  current = editor.Seal();
  ASSERT_EQ(39U, current->classes().options().half_buckets);
  ASSERT_EQ(3U, current->classes().handle_bits());
  ASSERT_EQ(2U, arena->migration_stats().count);
  ASSERT_EQ(5U, arena->migration_stats().entries);
  ASSERT_GT(arena->migration_stats().input_bytes, 0U);
  ASSERT_GT(arena->migration_stats().output_bytes, 0U);
  ASSERT_GT(arena->migration_stats().nanoseconds, 0U);
  CapsuleEvidence fourth(40, {4, 5});
  editor.Begin(current);
  ASSERT_OK(editor.Flush(0, {fourth.evidence()}, 28));
  current = editor.Seal();
  ASSERT_EQ(2U, arena->migration_stats().count);
  ASSERT_EQ(39U, current->classes().options().half_buckets);
  for (uint32_t identity : {1U, 2U, 3U, 4U, 5U}) {
    const auto probe = current->LookupIdentity(identity);
    ASSERT_EQ(ReadSourceProjection::Branch::kProven, probe.branch);
    ASSERT_EQ(identity == 1 ? 10U : identity == 2 ? 20U :
              identity == 3 ? 30U : 40U, probe.file_number);
  }
  // Lost coverage cannot be restored by a capacity/width migration.
  CapsuleEvidence missing(50, {5}, false);
  editor.Begin(current);
  ASSERT_OK(editor.Flush(0, {missing.evidence()}, 40));
  auto untrusted = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted,
            untrusted->LookupIdentity(1).branch);
  ASSERT_EQ(10U, pinned->LookupIdentity(1).file_number);
}

TEST(ReadProjectionTest, SingletonSourceOrderAndEvidenceExpansion) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadPackedClasses::Options options;
  options.half_buckets = 127;
  ReadSourceProjectionEditor editor;
  CapsuleEvidence first(10, {0, 3});
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                          {first.evidence()}, arena, true));
  auto singleton = editor.Seal();
  ASSERT_TRUE(singleton->singleton());
  ASSERT_EQ(0U, singleton->classes().entries());
  ASSERT_EQ(0U, singleton->classes().options().half_buckets);
  // Absent identities also route to the sole source: only its AMQ and full
  // key comparison decide membership. The projection grants no clean miss.
  for (uint32_t identity : {0U, 3U, 999U, UINT32_MAX}) {
    const auto probe = singleton->LookupIdentity(identity);
    ASSERT_EQ(ReadSourceProjection::Branch::kProven, probe.branch);
    ASSERT_EQ(10U, probe.file_number);
  }
  CapsuleEvidence second(20, {0, 7});
  editor.Begin(singleton);
  ASSERT_TRUE(editor.Flush(0, {second.evidence()}).IsNotSupported());
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                          {second.evidence(), first.evidence()}, arena, true));
  auto multiple = editor.Seal();
  ASSERT_FALSE(multiple->singleton());
  ASSERT_EQ(20U, multiple->LookupIdentity(0).file_number);
  ASSERT_EQ(10U, multiple->LookupIdentity(3).file_number);
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss,
            multiple->LookupIdentity(999).branch);
  ASSERT_EQ(10U, singleton->LookupIdentity(0).file_number);
  CapsuleEvidence gap(30, {0}, false, true);
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                          {gap.evidence()}, arena, true));
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted,
            editor.Seal()->LookupIdentity(0).branch);
  std::vector<ReadSourceProjectionEditor::RouteSpec> specs(1);
  specs[0] = {{0, 32}, options, true};
  std::vector<std::shared_ptr<const ReadSourceProjection>> images;
  ReadSourceProjectionEditor::RebuildStats stats;
  ASSERT_OK(ReadSourceProjectionEditor::RebuildSet({0, 3, 1}, specs,
      {first.evidence()}, arena, &images, &stats));
  ASSERT_TRUE(images[0]->singleton());
  ASSERT_EQ(0U, images[0]->classes().entries());
  ASSERT_EQ(10U, images[0]->LookupIdentity(999).file_number);
  ASSERT_OK(ReadSourceProjectionEditor::RebuildSet({0, 3, 1}, specs,
      {}, arena, &images, &stats));
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss,
            images[0]->LookupIdentity(0).branch);
  ASSERT_EQ(0U, images[0]->classes().options().half_buckets);
}

TEST(ReadProjectionTest, PersistentVectorLedgerIncludesPinnedAndPrivateImages) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadPackedClasses::Options options;
  options.half_buckets = 17;
  CapsuleEvidence first(10, {1, 2, 3});
  CapsuleEvidence entering(20, {4, 5, 6});
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, {0, 32}, options, {0, 3, 1},
                          {first.evidence()}, arena));
  auto base = editor.Seal();
  ASSERT_EQ(base->ReferencedBytes(), arena->live_bytes());
  const auto base_files = base->CanonicalFiles();
  editor.Begin(base);
  ASSERT_GT(arena->live_bytes(), base->ReferencedBytes());
  ASSERT_OK(editor.Flush(0, {entering.evidence()}));
  auto current = editor.Seal();
  ASSERT_EQ(base_files, base->CanonicalFiles());
  ASSERT_TRUE(base->MatchesCanonicalFiles(base_files));
  ASSERT_FALSE(current->MatchesCanonicalFiles(base_files));
  ASSERT_GT(arena->live_bytes(), current->ReferencedBytes());
  // The two images share packed chunks, counted only once in the allocation
  // account. Their private vector capacities and control objects are separate.
  ASSERT_LT(arena->live_bytes(), base->ReferencedBytes() + current->ReferencedBytes());
  base.reset();
  ASSERT_EQ(current->ReferencedBytes(), arena->live_bytes());
  ASSERT_GT(arena->peak_bytes(), arena->live_bytes());
  current.reset();
  ASSERT_EQ(0U, arena->live_bytes());
}

TEST(ReadProjectionTest, EvidenceGapsAndCapacityZeroFailClosed) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadPackedClasses::Options options;
  ReadSourceProjectionEditor editor;
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {0, 3, 1}, {}, arena));
  auto empty = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::State::kTrustedEmpty, empty->state());
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss, empty->LookupIdentity(0).branch);
  CapsuleEvidence points(10, {0, 3});
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {0, 3, 1}, {points.evidence()}, arena));
  auto no_capacity = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::State::kUntrusted, no_capacity->state());
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted,
            no_capacity->LookupIdentity(0).branch);
  options.half_buckets = 17;
  CapsuleEvidence gap(20, {1}, false, true);
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {0, 3, 1},
                          {gap.evidence(), points.evidence()}, arena));
  auto incomplete = editor.Seal();
  ASSERT_FALSE(incomplete->point_complete());
  ASSERT_TRUE(incomplete->range_complete());
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted,
            incomplete->LookupIdentity(3).branch);
  CapsuleEvidence range_gap(30, {}, true, false);
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {0, 3, 1},
                          {range_gap.evidence(), points.evidence()}, arena));
  auto no_range = editor.Seal();
  ASSERT_TRUE(no_range->point_complete());
  ASSERT_FALSE(no_range->range_complete());
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted,
            no_range->LookupIdentity(3).branch);
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {1, 3, 1},
                          {points.evidence()}, arena));
  ASSERT_FALSE(editor.Seal()->point_complete());
  ASSERT_OK(editor.Rebuild(0, {0, 12}, options, {0, 4, 1},
                          {points.evidence()}, arena));
  ASSERT_FALSE(editor.Seal()->point_complete());
}

TEST(ReadProjectionTest, ScopedRecoveryVisitsEachSegmentOnce) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadCapsuleBinding first_binding;
  first_binding.file_number = 10;
  first_binding.hash_protocol_generation = 3;
  first_binding.projection_scopes = first_binding.coverage_count = 3;
  ReadCapsuleBuilder first(3);
  ASSERT_OK(first.Add(0, 12));
  ASSERT_OK(first.Add(2, 77));
  std::string first_bytes;
  ASSERT_OK(first.Finish(first_binding, &first_bytes));
  ReadCapsuleView first_view;
  ASSERT_OK(first_view.Decode(first_bytes, first_binding));
  auto second_binding = first_binding;
  second_binding.file_number = 20;
  second_binding.coverage_begin = 1;
  second_binding.coverage_count = 1;
  ReadCapsuleBuilder second(3);
  ASSERT_OK(second.Add(1, 90));
  std::string second_bytes;
  ASSERT_OK(second.Finish(second_binding, &second_bytes));
  ReadCapsuleView second_view;
  ASSERT_OK(second_view.Decode(second_bytes, second_binding));
  std::vector<ReadSourceProjectionEditor::RouteSpec> specs(3);
  for (auto& spec : specs) {
    spec.classes = {0, 8};
    spec.geometry.half_buckets = 17;
  }
  std::vector<std::shared_ptr<const ReadSourceProjection>> images;
  ReadSourceProjectionEditor::RebuildStats stats;
  ASSERT_OK(ReadSourceProjectionEditor::RebuildSet({0, 3, 3}, specs,
      {{10, &first_view, 0, 3}, {20, &second_view, 1, 1}}, arena, &images, &stats));
  ASSERT_EQ(2U, stats.capsules_visited);
  ASSERT_EQ(3U, stats.segments_visited);
  ASSERT_EQ(3U, stats.identities_visited);
  ASSERT_EQ(10U, images[0]->LookupIdentity(12).file_number);
  ASSERT_EQ(10U, images[2]->LookupIdentity(77).file_number);
  ASSERT_EQ(20U, images[1]->LookupIdentity(90).file_number);
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss, images[1]->LookupIdentity(12).branch);
  // Missing evidence loses authority only in the placement-derived coverage.
  ASSERT_OK(ReadSourceProjectionEditor::RebuildSet({0, 3, 3}, specs,
      {{10, &first_view, 0, 3}, {20, nullptr, 1, 1}}, arena, &images, &stats));
  ASSERT_EQ(ReadSourceProjection::Branch::kProven, images[0]->LookupIdentity(12).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted, images[1]->LookupIdentity(12).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kProven, images[2]->LookupIdentity(77).branch);
}

TEST(ReadProjectionTest, RecycledSourceCodesKeepMarkersAndPinnedImagesValid) {
  CapsuleEvidence older(9, {2});  // An unconsumed alias requires a marker.
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadSourceProjectionEditor editor;
  ReadPackedClasses::Options geometry;
  geometry.half_buckets = 31;
  auto current = std::make_unique<CapsuleEvidence>(10, std::vector<uint32_t>{0, 1, 2});
  ASSERT_OK(editor.Rebuild(0, {0, 32}, geometry, {0, 3, 1},
                           {current->evidence(), older.evidence()}, arena));
  auto image = editor.Seal();
  auto pinned = image;
  for (uint64_t file = 11; file < 200; ++file) {
    auto output = std::make_unique<CapsuleEvidence>(file, std::vector<uint32_t>{0, 1});
    editor.Begin(image);
    ASSERT_OK(editor.Compact(0, {current->evidence()}, {output->evidence()}, {file, 9}));
    image = editor.Seal();
    ASSERT_LE(image->catalog_slots(), 3U);
    ASSERT_EQ(3U, image->classes().handle_bits());
    ASSERT_EQ(file, image->LookupIdentity(0).file_number);
    ASSERT_EQ(ReadSourceProjection::Branch::kRetired, image->LookupIdentity(2).branch);
    ASSERT_EQ(10U, pinned->LookupIdentity(0).file_number);
    ASSERT_EQ(10U, pinned->LookupIdentity(2).file_number);
    current = std::move(output);
  }
  editor.Begin(image);
  auto bad_input = current->evidence();
  bad_input.capsule = nullptr;
  CapsuleEvidence repaired(200, {0, 1});
  ASSERT_OK(editor.Compact(0, {bad_input, older.evidence()},
                           {repaired.evidence()}, {200}));
  image = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kUntrusted, image->LookupIdentity(0).branch);
  ASSERT_LE(image->catalog_slots(), 3U);
  ASSERT_OK(editor.Rebuild(0, {0, 32}, geometry, {0, 3, 1}, {repaired.evidence()}, arena));
  image = editor.Seal();
  ASSERT_EQ(ReadSourceProjection::Branch::kCleanMiss, image->LookupIdentity(2).branch);
  ASSERT_EQ(ReadSourceProjection::Branch::kProven, image->LookupIdentity(0).branch);
}

TEST(ReadProjectionTest, CreationSpanCanNarrowWithoutRewritingCapsule) {
  auto arena = std::make_shared<ReadProjectionArena>();
  ReadCapsuleBinding binding;
  binding.file_number = 17;
  binding.hash_protocol_generation = 3;
  binding.logical_level = 0;
  binding.projection_scopes = binding.coverage_count = 4;
  ReadCapsuleBuilder builder(4);
  ASSERT_OK(builder.Add(2, 89));
  std::string bytes;
  ASSERT_OK(builder.Finish(binding, &bytes));
  ReadCapsuleView view;
  ASSERT_OK(view.Decode(bytes, binding));
  const auto sealed_bytes = bytes;
  std::vector<ReadSourceProjectionEditor::RouteSpec> specs(4);
  for (auto& spec : specs) {
    spec.classes = {19, 8};
    spec.geometry.half_buckets = 17;
  }
  std::vector<std::shared_ptr<const ReadSourceProjection>> images;
  ReadSourceProjectionEditor::RebuildStats stats;
  ASSERT_OK(ReadSourceProjectionEditor::RebuildSet({0, 3, 4}, specs,
      {{17, &view, 2, 1}}, arena, &images, &stats));
  ASSERT_EQ(1U, stats.capsules_visited);
  ASSERT_EQ(1U, stats.identities_visited);
  ASSERT_EQ(17U, images[2]->LookupIdentity(89).file_number);
  for (uint32_t scope : {0U, 1U, 3U}) {
    ASSERT_EQ(ReadSourceProjection::State::kTrustedEmpty, images[scope]->state());
    ASSERT_TRUE(images[scope]->CanonicalFiles().empty());
  }
  EXPECT_EQ(sealed_bytes, bytes);
  // A move cannot hide actual points left outside its committed partition.
  EXPECT_TRUE(ReadSourceProjectionEditor::RebuildSet({0, 3, 4}, specs,
      {{17, &view, 1, 1}}, arena, &images, &stats).IsCorruption());
  ReadSourceProjectionEditor editor;
  EXPECT_TRUE(editor.Rebuild(1, specs[1].classes, specs[1].geometry,
      {0, 3, 4}, {{17, &view, 1, 1}}, arena).IsCorruption());
}

RouteReadTableOptions TableOptions() {
  RouteReadTableOptions o;
  o.hash_keys = {{11, 23, 37, 53}};
  o.counters = std::make_shared<RouteReadTableCounters>();
  return o;
}

// A real custom SST behind a controllable filesystem read endpoint. Counting
// the endpoint (rather than logical requests) proves that cache hits avoid IO
// and that miss errors, short reads and checksum requirements are preserved.
class RouteDataCacheTest : public ::testing::Test {
 protected:
  struct FileState {
    std::string bytes;
    std::atomic<uint64_t> reads{0};
    bool error = false;
    bool short_read = false;
  };
  class File final : public FSRandomAccessFile {
   public:
    explicit File(std::shared_ptr<FileState> state)
        : state_(std::move(state)) {}
    IOStatus Read(uint64_t offset, size_t n, const IOOptions&, Slice* result,
                  char* scratch, IODebugContext*) const override {
      ++state_->reads;
      const size_t available =
          offset < state_->bytes.size()
              ? state_->bytes.size() - static_cast<size_t>(offset)
              : 0;
      const size_t size = std::min(
          n, state_->short_read ? std::min(size_t{2}, available) : available);
      memcpy(
          scratch,
          state_->bytes.data() + std::min<size_t>(offset, state_->bytes.size()),
          size);
      *result = Slice(scratch, size);
      return state_->error ? IOStatus::IOError("injected data read failure")
                           : IOStatus::OK();
    }

   private:
    std::shared_ptr<FileState> state_;
  };
  void SetUp() override {
    options_.statistics = CreateDBStatistics();
    table_ = TableOptions();
    table_.block_size = 1024;
    options_.table_factory.reset(NewRouteReadTableFactory(table_));
    const auto path =
        test::PerThreadDBPath("route-data-cache-fixture") + ".sst";
    ImmutableOptions immutable(options_);
    MutableCFOptions mutable_options(options_);
    InternalKeyComparator cmp(options_.comparator);
    FileOptions file_options;
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(
        immutable.fs->NewWritableFile(path, file_options, &file, nullptr));
    WritableFileWriter writer(std::move(file), path, file_options);
    const std::string cf = "index";
    TableBuilderOptions build(
        immutable, mutable_options, cmp, nullptr, kNoCompression,
        mutable_options.compression_opts, 11, cf, 0, false,
        TableFileCreationReason::kCompaction, 0, 0, "db", "session", 0, 71);
    std::unique_ptr<TableBuilder> builder(
        options_.table_factory->NewTableBuilder(build, &writer));
    for (unsigned seq = 100; seq >= 21; --seq)
      builder->Add(InternalKey("chain", seq, kTypeValue).Encode(),
                   std::to_string(seq) + std::string(2048, 'v'));
    builder->Add(InternalKey("deleted", 100, kTypeDeletion).Encode(), "");
    builder->Add(InternalKey("point", 100, kTypeValue).Encode(), "payload");
    ASSERT_OK(builder->Finish());
    builder.reset();
    ASSERT_OK(writer.Close());
    state_ = std::make_shared<FileState>();
    ASSERT_OK(ReadFileToString(Env::Default(), path, &state_->bytes));
    ASSERT_OK(immutable.fs->DeleteFile(path, IOOptions(), nullptr));
  }
  Status Open(std::shared_ptr<Cache> cache,
              std::unique_ptr<TableReader>* reader) {
    table_.block_cache = std::move(cache);
    options_.table_factory.reset(NewRouteReadTableFactory(table_));
    ImmutableOptions immutable(options_);
    const std::shared_ptr<const SliceTransform> prefix;
    EnvOptions env;
    InternalKeyComparator cmp(options_.comparator);
    TableReaderOptions read(immutable, prefix, env, cmp, false, false, false,
                            0);
    read.column_family_id = 11;
    auto file = std::make_unique<RandomAccessFileReader>(
        std::make_unique<File>(state_), "route-cache-fixture", immutable.clock);
    return options_.table_factory->NewTableReader(
        ReadOptions(), read, std::move(file), state_->bytes.size(), reader,
        false);
  }
  Status Latest(TableReader* reader, const ReadOptions& ro,
                PinnableSlice* value) {
    ReadLookupContext query;
    TableReader::LatestPointResult result;
    Status s = reader->GetLatestPoint(ro, "point", 100, &query, value, &result);
    if (s.ok()) {
      EXPECT_EQ(TableReader::LatestPointResult::kValue, result);
    }
    return s;
  }
  Status Full(TableReader* reader, const ReadOptions& ro, const Slice& key,
              SequenceNumber sequence, PinnableSlice* value, bool* found) {
    *found =
        true;  // MarkKeyMayExist changes this to false on a cache-only miss.
    ReadLookupContext query;
    SequenceNumber covering = 0;
    GetContext get(options_.comparator, nullptr, nullptr, nullptr,
                   GetContext::kNotFound, key, value, nullptr, found, nullptr,
                   true, &covering, options_.env->GetSystemClock().get());
    get.SetRouteReadQuery(&query);
    return reader->Get(ro,
                       InternalKey(key, sequence, kValueTypeForSeek).Encode(),
                       &get, nullptr);
  }
  Options options_;
  RouteReadTableOptions table_;
  std::shared_ptr<FileState> state_;
};

TEST_F(RouteDataCacheTest, SuppliedCacheIsIgnoredAndEveryHitReadsStorage) {
  for (bool enabled : {false, true}) {
    auto cache = enabled ? NewLRUCache(1U << 20) : nullptr;
    std::unique_ptr<TableReader> reader;
    ASSERT_OK(Open(cache, &reader));
    const auto before = state_->reads.load();
    const auto requests = table_.counters->data_block_requests.load();
    PinnableSlice saved;
    ASSERT_OK(Latest(reader.get(), ReadOptions(), &saved));
    EXPECT_EQ("payload", saved.ToString());
    EXPECT_EQ(before + 1, state_->reads.load());
    PinnableSlice another;
    ASSERT_OK(Latest(reader.get(), ReadOptions(), &another));
    EXPECT_EQ("payload", another.ToString());
    EXPECT_EQ(before + 2, state_->reads.load());
    EXPECT_EQ(requests + 2, table_.counters->data_block_requests.load());
    ReadOptions cache_only;
    cache_only.read_tier = kBlockCacheTier;
    bool found = true;
    ASSERT_OK(Full(reader.get(), cache_only, "point", 100, &another, &found));
    EXPECT_FALSE(found);
    const auto after = state_->reads.load();
    ASSERT_OK(Full(reader.get(), cache_only, "chain", 100, &another, &found));
    EXPECT_FALSE(found);  // uncached member, no IO permitted
    EXPECT_EQ(after, state_->reads.load());
    if (cache) {
      EXPECT_EQ(0U, cache->GetUsage());
    }
    reader.reset();
    if (cache) {
      EXPECT_EQ(0U, cache->GetUsage());
    }
    EXPECT_EQ("payload", saved.ToString());
  }
}

TEST_F(RouteDataCacheTest, FillCacheAndCapacityCannotEnableCaching) {
  for (bool tiny : {false, true}) {
    auto cache = NewLRUCache(tiny ? 1 : 1U << 20, 0, true);
    std::unique_ptr<TableReader> reader;
    ASSERT_OK(Open(cache, &reader));
    ReadOptions no_fill;
    no_fill.fill_cache = false;
    const auto before = state_->reads.load();
    PinnableSlice value;
    ASSERT_OK(Latest(reader.get(), no_fill, &value));
    ASSERT_OK(Latest(reader.get(), no_fill, &value));
    EXPECT_EQ(before + 2, state_->reads.load());
    EXPECT_EQ(0U, cache->GetUsage());
    ASSERT_OK(Latest(reader.get(), ReadOptions(), &value));
    ASSERT_OK(Latest(reader.get(), no_fill, &value));
    EXPECT_EQ(before + 4, state_->reads.load());
    EXPECT_EQ("payload", value.ToString());
    if (tiny) {
      EXPECT_EQ(0U, cache->GetUsage());
    }
  }

}

TEST_F(RouteDataCacheTest, ErrorAndTruncationAreNeverCached) {
  for (bool enabled : {false, true}) {
    auto cache = enabled ? NewLRUCache(1U << 20) : nullptr;
    std::unique_ptr<TableReader> reader;
    ASSERT_OK(Open(cache, &reader));
    PinnableSlice value;
    state_->error = true;
    EXPECT_TRUE(Latest(reader.get(), ReadOptions(), &value).IsIOError());
    if (cache) {
      EXPECT_EQ(0U, cache->GetUsage());
    }
    state_->error = false;
    state_->short_read = true;
    EXPECT_TRUE(Latest(reader.get(), ReadOptions(), &value).IsCorruption());
    if (cache) {
      EXPECT_EQ(0U, cache->GetUsage());
    }
    state_->short_read = false;
    ASSERT_OK(Latest(reader.get(), ReadOptions(), &value));
    EXPECT_EQ("payload", value.ToString());
  }
}

TEST_F(RouteDataCacheTest,
       EveryVerifiedReadAndVerifyChecksumUseStorage) {
  auto cache = NewLRUCache(1U << 20);
  std::unique_ptr<TableReader> reader;
  ASSERT_OK(Open(cache, &reader));
  ReadOptions unverified;
  unverified.verify_checksums = false;
  PinnableSlice value;
  ASSERT_OK(Latest(reader.get(), unverified, &value));
  // Use the exact directory to damage only this DATA frame's checksum.
  ReadHeadDirectory directory(BytewiseComparator());
  const auto footer = state_->bytes.size() - 64;
  const uint64_t directory_offset =
      DecodeFixed64(state_->bytes.data() + footer);
  const uint64_t directory_size =
      DecodeFixed64(state_->bytes.data() + footer + 8);
  ASSERT_OK(directory.Decode(
      Slice(state_->bytes.data() + directory_offset, directory_size)));
  uint32_t id;
  ASSERT_OK(directory.FindHeadBlock("point", &id));
  ReadHeadDirectory::Block block;
  ASSERT_OK(directory.PhysicalBlock(id, &block));
  state_->bytes[block.offset + block.size - 1] ^= 1;
  const auto before = state_->reads.load();
  ASSERT_OK(Latest(reader.get(), unverified, &value));
  EXPECT_EQ(before + 1, state_->reads.load());
  EXPECT_TRUE(Latest(reader.get(), ReadOptions(), &value).IsCorruption());
  EXPECT_EQ(before + 2, state_->reads.load());
  state_->bytes[block.offset + block.size - 1] ^= 1;
  ASSERT_OK(Latest(reader.get(), ReadOptions(), &value));
  state_->bytes[block.offset + block.size - 1] ^= 1;
  EXPECT_TRUE(Latest(reader.get(), ReadOptions(), &value).IsCorruption());
  EXPECT_TRUE(reader
                  ->VerifyChecksum(ReadOptions(),
                                   TableReaderCaller::kUserVerifyChecksum)
                  .IsCorruption());
  reader.reset();
  EXPECT_EQ(0U, cache->GetUsage());
  ASSERT_OK(Open(cache, &reader));
  EXPECT_TRUE(Latest(reader.get(), ReadOptions(), &value).IsCorruption());
}

TEST_F(RouteDataCacheTest,
       SuppliedSharedCacheDoesNotAffectHistoryIteratorOrConcurrentCalls) {
  auto cache = NewLRUCache(4U << 20);
  std::unique_ptr<TableReader> first, second;
  ASSERT_OK(Open(cache, &first));
  ASSERT_OK(Open(cache, &second));
  PinnableSlice saved;
  ASSERT_OK(Latest(first.get(), ReadOptions(), &saved));
  auto before = state_->reads.load();
  ASSERT_OK(Latest(second.get(), ReadOptions(), &saved));
  EXPECT_EQ(before + 1, state_->reads.load());  // each reader performs IO
  bool found = false;
  ASSERT_OK(Full(first.get(), ReadOptions(), "chain", 22, &saved, &found));
  EXPECT_TRUE(found);
  EXPECT_EQ("22" + std::string(2048, 'v'), saved.ToString());
  std::unique_ptr<InternalIterator> iter(
      first->NewIterator(ReadOptions(), nullptr, nullptr, false,
                         TableReaderCaller::kUserIterator));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  cache->EraseUnRefEntries();
  unsigned count = 0;
  for (; iter->Valid(); iter->Next()) ++count;
  EXPECT_EQ(82U, count);
  ASSERT_OK(iter->status());
  std::atomic<unsigned> failures{0};
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i)
    threads.emplace_back([&] {
      for (unsigned n = 0; n < 1000; ++n) {
        PinnableSlice value;
        if (!Latest(first.get(), ReadOptions(), &value).ok() ||
            value != Slice("payload"))
          ++failures;
      }
    });
  for (auto& thread : threads) thread.join();
  EXPECT_EQ(0U, failures.load());
  iter.reset();
  first.reset();
  ASSERT_OK(Latest(second.get(), ReadOptions(), &saved));
  second.reset();
  EXPECT_EQ(0U, cache->GetUsage());
  EXPECT_EQ("payload", saved.ToString());
}

TEST(ReadTableTest, CacheAndNativeMetadataOptionsAreAlwaysDisabled) {
  auto table = TableOptions();
  auto cache = NewLRUCache(1U << 20);
  std::weak_ptr<Cache> weak = cache;
  table.block_cache = cache;
  table.cache_index_and_filter_blocks = true;
  Options options;
  options.create_if_missing = true;
  options.table_factory.reset(NewRouteReadTableFactory(table));
  table.block_cache.reset();
  cache.reset();
  EXPECT_TRUE(weak.expired());  // factory does not retain even unused caches
  const auto* effective =
      options.table_factory->GetOptions<RouteReadTableOptions>();
  ASSERT_NE(nullptr, effective);
  EXPECT_EQ(nullptr, effective->block_cache);
  EXPECT_FALSE(effective->cache_index_and_filter_blocks);
  ASSERT_OK(options.table_factory->ValidateOptions(
      DBOptions(options), ColumnFamilyOptions(options)));
  const auto path = test::PerThreadDBPath("route-force-no-cache");
  DB* db = nullptr;
  ASSERT_OK(DB::Open(options, path, &db));
  ASSERT_OK(db->Put(WriteOptions(), "key", "value"));
  ASSERT_OK(db->Flush(FlushOptions()));
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), "key", &value));
  EXPECT_EQ("value", value);
  delete db;
  ASSERT_OK(DestroyDB(path, options));
  ConfigOptions config;
  config.ignore_unknown_options = false;
  for (const std::string option :
       {"block_cache=1T", "cache_index_and_filter_blocks=true",
        "filter_policy=BloomFilter:10", "index_type=kBinarySearch",
        "partition_filters=true", "pin_top_level_index_and_filter=true",
        "block_cache={id=UnsupportedCache;capacity=1T}"}) {
    std::shared_ptr<TableFactory> parsed;
    ASSERT_OK(TableFactory::CreateFromString(
        config, "{id=RouteReadTable; hash_keys=11:23:37:53; " + option + ";}",
        &parsed));
    effective = parsed->GetOptions<RouteReadTableOptions>();
    ASSERT_NE(nullptr, effective);
    EXPECT_EQ(nullptr, effective->block_cache);
    EXPECT_FALSE(effective->cache_index_and_filter_blocks);
    // Reconfiguring an existing factory must also keep everything disabled.
    ASSERT_OK(parsed->ConfigureFromString(config, option));
    EXPECT_EQ(nullptr, effective->block_cache);
    EXPECT_FALSE(effective->cache_index_and_filter_blocks);
    // Unrelated unknown options are still diagnosed.
    EXPECT_FALSE(parsed->ConfigureFromString(config, "unknown_setting=1").ok());
  }
}

TEST(ReadTableTest, ExactShardedRequestCounterIncludesThreadSlotCollisions) {
  RouteReadTableCounters counters;
  std::vector<std::thread> threads;
  std::atomic<uint32_t> failures{0};
  for (unsigned t = 0; t < 160; ++t)
    threads.emplace_back([&] {
      const auto before = RouteReadDataBlockCounter::ThreadRequests();
      for (unsigned i = 0; i < 10000; ++i) ++counters.data_block_requests;
      if (RouteReadDataBlockCounter::ThreadRequests() - before != 10000)
        ++failures;
    });
  for (auto& thread : threads) thread.join();
  ASSERT_EQ(1600000U, counters.data_block_requests.load());
  ASSERT_EQ(0U, failures.load());
  counters.data_block_requests.store(0);
  ASSERT_EQ(0U, counters.data_block_requests.load());
}

TEST(ReadTableTest, DirectPointBlockMatchesFullReaderAcrossRestartVersionChains) {
  for (uint32_t seed : {7U, 29U, 101U}) {
    std::mt19937 random(seed);
    std::set<std::string> users{"", std::string(600, 'z'), "a", "aa"};
    for (unsigned i = 0; i < 120; ++i)
      users.insert(std::string(random() % 450, char('a' + i % 20)) +
                   std::string(1, '\0') + std::to_string(i));
    for (unsigned interval : {1U, 4U, 16U}) {
      BlockBuilder builder(interval);
      for (const auto& user : users) {
        const unsigned versions = 1 + random() % 45;
        for (unsigned v = 0; v < versions; ++v) {
          const auto type = v == 0 && user.size() % 7 == 0 ? kTypeDeletion : kTypeValue;
          builder.Add(InternalKey(user, 1000 - v, type).Encode(),
                      std::string(random() % 150, char('A' + v % 26)));
        }
      }
      std::string encoded = builder.Finish().ToString();
      Block block{BlockContents{Slice(encoded)}};
      std::unique_ptr<DataBlockIter> full(block.NewDataIterator(
          BytewiseComparator(), kDisableGlobalSequenceNumber));
      std::vector<std::string> queries(users.begin(), users.end());
      for (const auto& user : users) queries.push_back(user + '\0');
      queries.push_back(std::string(601, 'z'));
      for (const auto& user : queries) {
        char scratch[256];
        IterKey decoded;
        decoded.UseScratchBuffer(scratch, sizeof(scratch));
        Slice value;
        uint64_t tag;
        bool matched;
        ASSERT_OK(FindReadTablePoint(encoded, user, &decoded, &value, &tag, &matched));
        full->SeekToUserKeyHead(user);
        ASSERT_OK(full->status());
        const bool expected = full->Valid() && ExtractUserKey(full->key()) == Slice(user);
        ASSERT_EQ(expected, matched);
        if (matched) {
          ASSERT_EQ(full->key(), decoded.GetInternalKey());
          ASSERT_EQ(full->value(), value);
          ASSERT_EQ(DecodeFixed64(full->key().data() + full->key().size() - 8), tag);
        }
      }
    }
  }
}

TEST(ReadTableTest, DirectPointBlockRejectsMalformedLengthsOffsetsAndTypes) {
  BlockBuilder builder(16);
  builder.Add(InternalKey("a", 100, kTypeValue).Encode(), "value");
  const std::string good = builder.Finish().ToString();
  std::vector<std::string> damaged;
  for (unsigned size = 0; size < 8; ++size) damaged.push_back(good.substr(0, size));
  damaged.push_back(good);
  EncodeFixed32(damaged.back().data() + good.size() - 4, UINT32_MAX);
  damaged.push_back(good);
  EncodeFixed32(damaged.back().data() + good.size() - 8, UINT32_MAX);
  damaged.push_back(good);
  damaged.back()[0] = 1;  // restart cannot borrow a preceding prefix
  damaged.push_back(good);
  damaged.back()[2] = 127;  // value extends beyond the entry region
  damaged.push_back(good);
  damaged.back()[4] = char(255);  // invalid internal-key type
  for (const auto& bytes : damaged) {
    IterKey decoded;
    Slice value;
    uint64_t tag;
    bool matched;
    EXPECT_TRUE(FindReadTablePoint(bytes, "a", &decoded, &value, &tag, &matched).IsCorruption());
    EXPECT_FALSE(matched);
  }
}

TEST(ReadTableTest, DirectPointBlockUsesCustomOrderAcrossRestartVersionChains) {
  const Comparator* cmp = ReverseBytewiseComparator();
  for (unsigned interval : {1U, 4U, 16U}) {
    std::vector<std::string> users;
    for (unsigned i = 0; i < 260; ++i)
      users.push_back(std::string(8, 'm') + Key(i) + std::string(i % 400, 'x'));
    std::sort(users.begin(), users.end(), [cmp](const auto& a, const auto& b) {
      return cmp->Compare(a, b) < 0;
    });
    BlockBuilder builder(interval);
    for (const auto& user : users) {
      for (unsigned v = 0; v < 33; ++v)
        builder.Add(
            InternalKey(user, 100 - v, v == 0 ? kTypeDeletion : kTypeValue)
                .Encode(),
            "version-" + std::to_string(v));
    }
    const std::string encoded = builder.Finish().ToString();
    Block block{BlockContents{Slice(encoded)}};
    std::unique_ptr<DataBlockIter> full(
        block.NewDataIterator(cmp, kDisableGlobalSequenceNumber));
    std::vector<std::string> queries = users;
    for (const auto& user : users) queries.push_back(user + '\0');
    for (const auto& user : queries) {
      IterKey decoded;
      Slice value;
      uint64_t tag;
      bool matched;
      ASSERT_OK(FindReadTablePoint(encoded, user, &decoded, &value, &tag,
                                   &matched, cmp));
      full->SeekToUserKeyHead(user);
      ASSERT_OK(full->status());
      const bool expected =
          full->Valid() && ExtractUserKey(full->key()) == Slice(user);
      ASSERT_EQ(expected, matched);
      if (matched) {
        ASSERT_EQ(full->key(), decoded.GetInternalKey());
        ASSERT_EQ(full->value(), value);
      }
    }
  }
}

TEST(ReadTableTest, LogicalOutputScopedEvidenceBottomRoleAndDamageIsolation) {
  const std::string path = test::PerThreadDBPath("route-read-output-context");
  Options options;
  const auto table_options = TableOptions();
  options.table_factory.reset(NewRouteReadTableFactory(table_options));
  ImmutableOptions immutable(options);
  MutableCFOptions mutable_options(options);
  InternalKeyComparator comparator(options.comparator);
  FileOptions file_options;
  const std::string cf_name = "index";
  for (bool bottom : {false, true}) {
    const std::string filename = path + (bottom ? "-bottom.sst" : "-upper.sst");
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable.fs->NewWritableFile(filename, file_options, &file, nullptr));
    auto writer = std::make_unique<WritableFileWriter>(
        std::move(file), filename, file_options);
    TableBuilderOptions build(
        immutable, mutable_options, comparator, nullptr, kNoCompression,
        mutable_options.compression_opts, 11, cf_name, 0, false,
        TableFileCreationReason::kCompaction, 0, 0, "db", "session", 0, 71);
    auto context = std::make_shared<ReadTableBuildContext>();
    context->output_capsules = std::make_shared<ReadCapsuleOutputs>();
    context->bottom = bottom;
    context->binding.cf_id = 11;
    context->binding.file_number = 71;
    context->binding.hash_protocol_generation = table_options.hash_generation;
    context->binding.logical_level = bottom ? 5 : 3;
    context->binding.logical_partition = 1;
    context->binding.fifo_lineage = 97;
    context->binding.projection_scopes = 16;
    context->binding.coverage_begin = 4;
    context->binding.coverage_count = 4;
    context->scope_for_key = [](const Slice&, uint32_t identity) {
      return 4 + identity % 4;
    };
    build.route_read_context = context;
    std::unique_ptr<TableBuilder> builder(
        options.table_factory->NewTableBuilder(build, writer.get()));
    ReadHashProtocol protocol;
    protocol.cf_id = 11;
    protocol.normalization_id = table_options.normalization_id;
    protocol.SetKeys(table_options.hash_keys);
    std::set<std::pair<uint32_t, uint32_t>> expected;
    for (uint32_t i = 0; i < 2000; ++i) {
      const std::string user = Key(i);
      const auto identity = protocol.Hash(user).identity();
      expected.emplace(4 + identity % 4, identity);
      builder->Add(InternalKey(user, 100, kTypeValue).Encode(),
                   std::string(100, 'v'));
    }
    builder->Add(InternalKey(Key(10), 101, kTypeRangeDeletion).Encode(), Key(20));
    ASSERT_OK(builder->Finish());
    const auto size = builder->FileSize();
    EXPECT_EQ(2001U, builder->GetTableProperties().num_entries);
    EXPECT_EQ(1U, builder->GetTableProperties().num_range_deletions);
    EXPECT_EQ(1U, builder->GetTableProperties().num_deletions);
    EXPECT_EQ(0U, builder->GetTableProperties().index_size);
    EXPECT_EQ(0U, builder->GetTableProperties().filter_size);
    builder.reset();
    ASSERT_OK(writer->Close());
    writer.reset();

    std::unique_ptr<RandomAccessFileReader> source;
    ASSERT_OK(RandomAccessFileReader::Create(immutable.fs, filename, file_options,
                                           &source, nullptr));
    ReadCapsuleBinding binding;
    std::string bytes;
    ASSERT_OK(ReadRouteTableCapsule(source.get(), size, &binding, &bytes));
    const std::string good_bytes = bytes;
    for (unsigned mismatch = 0; mismatch < 3; ++mismatch) {
      auto wrong = table_options;
      if (mismatch == 0) ++wrong.hash_keys[0];
      if (mismatch == 1) ++wrong.normalization_id;
      if (mismatch == 2) ++wrong.hash_generation;
      bytes = good_bytes;
      uint64_t metadata_read = 0;
      ASSERT_TRUE(ReadRouteTableCapsule(source.get(), size, &binding, &bytes,
                                       &metadata_read, &wrong).IsCorruption());
      ASSERT_TRUE(bytes.empty());
      ASSERT_GT(metadata_read, 64U);
    }
    ASSERT_OK(ReadRouteTableCapsule(source.get(), size, &binding, &bytes,
                                    nullptr, &table_options));
    ASSERT_EQ(good_bytes, bytes);
    ASSERT_EQ(1U, context->output_capsules->size());
    const auto sealed = context->output_capsules->Find(71);
    ASSERT_NE(nullptr, sealed);
    EXPECT_EQ(bytes, sealed->bytes);
    EXPECT_EQ(binding.file_number, sealed->binding.file_number);
    EXPECT_EQ(!bottom, sealed->view.point_complete());
    EXPECT_TRUE(context->output_capsules->Record(binding, bytes).IsCorruption());
    EXPECT_EQ(2U, binding.format_generation);
    EXPECT_EQ(context->binding.logical_level, binding.logical_level);
    EXPECT_EQ(97U, binding.fifo_lineage);
    EXPECT_EQ(16U, binding.projection_scopes);
    EXPECT_EQ(4U, binding.coverage_begin);
    EXPECT_EQ(4U, binding.coverage_count);
    EXPECT_EQ(!bottom, binding.point_complete);
    ReadCapsuleView view;
    ASSERT_OK(view.Decode(bytes, binding));
    std::set<std::pair<uint32_t, uint32_t>> actual;
    ASSERT_OK(view.Visit([&](uint32_t scope, const Slice& identities) {
      for (size_t off = 0; off < identities.size(); off += 4)
        actual.emplace(scope, DecodeFixed32(identities.data() + off));
      return Status::OK();
    }));
    if (bottom) {
      EXPECT_TRUE(actual.empty());
      EXPECT_EQ(108U, bytes.size());
    } else {
      EXPECT_EQ(expected, actual);
    }
    // Physical L0 must not widen a logical bottom file back to upper width.
    std::unique_ptr<TableProperties> properties;
    RouteReadTableOptions recovered;
    ASSERT_OK(ReadRouteTableMetadata(source.get(), size, &properties, &recovered));
    EXPECT_EQ(bottom ? table_options.bottom_columns : table_options.prepared_columns,
              recovered.prepared_columns);
    EXPECT_EQ(1U, properties->num_deletions);
    EXPECT_EQ(1U, properties->num_range_deletions);
    TableReaderOptions read(immutable, nullptr, EnvOptions(), comparator,
                            false, false, false, 0);
    read.column_family_id = 12;
    std::unique_ptr<TableReader> reader;
    ASSERT_TRUE(options.table_factory->NewTableReader(
        ReadOptions(), read, std::move(source), size, &reader, false).IsCorruption());
    ASSERT_EQ(nullptr, reader);
    ASSERT_OK(RandomAccessFileReader::Create(immutable.fs, filename, file_options,
                                           &source, nullptr));
    read.column_family_id = 11;
    ASSERT_OK(options.table_factory->NewTableReader(
        ReadOptions(), read, std::move(source), size, &reader, false));
    {
      const std::string absent = Key(3000);
      PinnableSlice value;
      SequenceNumber covering = 0;
      GetContext get(options.comparator, nullptr, nullptr, nullptr,
                     GetContext::kNotFound, absent, &value, nullptr, nullptr,
                     nullptr, true, &covering, immutable.clock);
      // Point absence must never skip this table's independent range payload.
      ASSERT_TRUE(reader->MayContainLatestPoint(absent, get.RouteReadQuery()));
    }
    std::string reader_bytes;
    ReadCapsuleBinding reader_binding;
    ASSERT_OK(reader->ReadRouteCapsule(&reader_binding, &reader_bytes));
    EXPECT_EQ(bytes, reader_bytes);
    ASSERT_OK(reader->VerifyChecksum(ReadOptions(), TableReaderCaller::kUserGet));
    reader.reset();

    // Locate the independent capsule through the checksum-protected catalog,
    // then damage its payload. Point/iterator reads still work; integrity and
    // evidence checks reject the damage. No native reader/index is available.
    std::string footer(64, '\0');
    std::unique_ptr<RandomAccessFileReader> raw;
    ASSERT_OK(RandomAccessFileReader::Create(immutable.fs, filename, file_options,
                                           &raw, nullptr));
    Slice result;
    ASSERT_OK(raw->Read(IOOptions(), size - 64, 64, &result, footer.data(), nullptr, Env::IO_TOTAL));
    footer.assign(result.data(), result.size());
    const auto catalog_offset = DecodeFixed64(footer.data() + 32);
    std::string catalog_header(240, '\0');
    ASSERT_OK(raw->Read(IOOptions(), catalog_offset, 240, &result,
                       catalog_header.data(), nullptr, Env::IO_TOTAL));
    catalog_header.assign(result.data(), result.size());
    // V2 wire stores point deletions (zero here); runtime TableProperties
    // includes the range deletion. This also covers decoding existing v2 SSTs.
    EXPECT_EQ(0U, DecodeFixed64(catalog_header.data() + 112));
    EXPECT_EQ(1U, DecodeFixed64(catalog_header.data() + 120));
    const auto capsule_offset = DecodeFixed64(catalog_header.data() + 188);
    raw.reset();
    std::unique_ptr<FSRandomRWFile> mutation;
    ASSERT_OK(immutable.fs->NewRandomRWFile(filename, file_options, &mutation, nullptr));
    const char damaged = static_cast<char>(bytes[104] ^ 1);
    ASSERT_OK(mutation->Write(capsule_offset + 104, Slice(&damaged, 1), IOOptions(), nullptr));
    ASSERT_OK(mutation->Close(IOOptions(), nullptr));
    ASSERT_OK(RandomAccessFileReader::Create(immutable.fs, filename, file_options,
                                           &source, nullptr));
    ASSERT_TRUE(ReadRouteTableCapsule(source.get(), size, &binding, &bytes).IsCorruption());
    EXPECT_TRUE(bytes.empty());
    ASSERT_OK(options.table_factory->NewTableReader(
        ReadOptions(), read, std::move(source), size, &reader, false));
    ASSERT_TRUE(reader->ReadRouteCapsule(&binding, &bytes).IsCorruption());
    TableReader::LatestPointResult direct_result;
    ReadLookupContext direct_query;
    PinnableSlice direct_value;
    const auto direct_before = table_options.counters->data_block_requests.load();
    ASSERT_OK(reader->GetLatestPoint(ReadOptions(), Key(0), kMaxSequenceNumber,
                                    &direct_query, &direct_value, &direct_result));
    EXPECT_EQ(TableReader::LatestPointResult::kNeedsFullReader, direct_result);
    EXPECT_EQ(direct_before, table_options.counters->data_block_requests.load());
    ASSERT_TRUE(reader->VerifyChecksum(
        ReadOptions(), TableReaderCaller::kUserVerifyChecksum).IsCorruption());
    table_options.counters->data_block_requests.store(0);
    for (uint32_t i = 0; i < 2000; ++i) {
      const std::string user = Key(i);
      PinnableSlice value;
      SequenceNumber covering = 0;
      GetContext get(options.comparator, nullptr, nullptr, nullptr,
                     GetContext::kNotFound, user, &value, nullptr, nullptr,
                     nullptr, true, &covering, immutable.clock);
      ASSERT_OK(reader->Get(ReadOptions(),
          InternalKey(user, kMaxSequenceNumber, kValueTypeForSeek).Encode(),
          &get, nullptr));
      ASSERT_EQ(GetContext::kFound, get.State());
      EXPECT_EQ(std::string(100, 'v'), value.ToString());
    }
    EXPECT_EQ(2000U, table_options.counters->data_block_requests.load());
    PinnableSlice saved_point;
    {
      const std::string user = Key(0);
      SequenceNumber covering = 0;
      GetContext get(options.comparator, nullptr, nullptr, nullptr,
                     GetContext::kNotFound, user, &saved_point, nullptr, nullptr,
                     nullptr, true, &covering, immutable.clock);
      ASSERT_OK(reader->Get(ReadOptions(),
          InternalKey(user, kMaxSequenceNumber, kValueTypeForSeek).Encode(),
          &get, nullptr));
      ASSERT_EQ(GetContext::kFound, get.State());
      ASSERT_FALSE(saved_point.IsPinned());  // owns a copy, never Get's scratch
    }
    PinnedIteratorsManager pins;
    std::unique_ptr<InternalIterator> iterator(reader->NewIterator(
        ReadOptions(), nullptr, nullptr, false, TableReaderCaller::kUserIterator));
    uint32_t count = 0;
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) ++count;
    ASSERT_OK(iterator->status());
    EXPECT_EQ(2000U, count);
    pins.StartPinning();
    iterator->SetPinnedItersMgr(&pins);
    const auto seek_requests = table_options.counters->data_block_requests.load();
    iterator->Seek(InternalKey(Key(0), 100, kTypeValue).Encode());
    ASSERT_TRUE(iterator->Valid());
    ASSERT_TRUE(iterator->IsValuePinned());
    const Slice first_value = iterator->value();
    iterator->Seek(InternalKey(Key(1), 100, kTypeValue).Encode());
    ASSERT_TRUE(iterator->Valid());
    EXPECT_EQ(Key(1), ExtractUserKey(iterator->key()).ToString());
    const Slice second_value = iterator->value();
    iterator->SeekForPrev(InternalKey(Key(1), 100, kTypeValue).Encode());
    ASSERT_TRUE(iterator->Valid());
    EXPECT_EQ(Key(1), ExtractUserKey(iterator->key()).ToString());
    iterator->SeekToFirst();
    ASSERT_TRUE(iterator->Valid());
    EXPECT_EQ(Key(0), ExtractUserKey(iterator->key()).ToString());
    EXPECT_EQ(seek_requests + 1,
              table_options.counters->data_block_requests.load());
    iterator->SeekToLast();
    ASSERT_TRUE(iterator->Valid());
    iterator.reset();
    reader.reset();
    // Both the reused first block and the later current block survive reader
    // and iterator destruction until the pin manager releases their owners.
    EXPECT_EQ(std::string(100, 'v'), first_value.ToString());
    EXPECT_EQ(std::string(100, 'v'), second_value.ToString());
    EXPECT_EQ(std::string(100, 'v'), saved_point.ToString());
    pins.ReleasePinnedData();
    ASSERT_OK(immutable.fs->DeleteFile(filename, IOOptions(), nullptr));
  }
}

TEST(ReadTableTest, RequestAdmissionSurvivesReaderReleaseAndDifferentFile) {
  const std::string path = test::PerThreadDBPath("route-read-query-reader-release");
  Options options;
  const auto table_options = TableOptions();
  options.table_factory.reset(NewRouteReadTableFactory(table_options));
  ImmutableOptions immutable(options);
  MutableCFOptions mutable_options(options);
  InternalKeyComparator comparator(options.comparator);
  FileOptions file_options;
  const std::string cf_name = "index";
  auto build_file = [&](uint64_t number, const std::string& user,
                        const std::string& value, uint64_t* size) {
    const std::string filename = path + "-" + std::to_string(number) + ".sst";
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable.fs->NewWritableFile(filename, file_options, &file, nullptr));
    WritableFileWriter writer(std::move(file), filename, file_options);
    TableBuilderOptions build(immutable, mutable_options, comparator, nullptr,
        kNoCompression, mutable_options.compression_opts, 11, cf_name, 0, false,
        TableFileCreationReason::kCompaction, 0, 0, "db", "session", 0, number);
    std::unique_ptr<TableBuilder> builder(
        options.table_factory->NewTableBuilder(build, &writer));
    builder->Add(InternalKey(user, 100, kTypeValue).Encode(), value);
    // The second reader exercises corruption/truncation with independent
    // handles prepared, rather than only testing the small-file decline.
    if (number == 72) {
      for (unsigned i = 0; i < 1500; ++i)
        builder->Add(InternalKey(user + '\0' + Key(i), 100, kTypeValue).Encode(),
                     std::string(800, 'x'));
    }
    ASSERT_OK(builder->Finish());
    *size = builder->FileSize();
    builder.reset();
    ASSERT_OK(writer.Close());
  };
  const EnvOptions env_options;
  const std::shared_ptr<const SliceTransform> prefix;
  TableReaderOptions read(immutable, prefix, env_options, comparator,
                          false, false, false, 0);
  read.column_family_id = 11;
  auto open_file = [&](uint64_t number, uint64_t size,
                       std::unique_ptr<TableReader>* reader) {
    std::unique_ptr<RandomAccessFileReader> file;
    ASSERT_OK(RandomAccessFileReader::Create(immutable.fs,
        path + "-" + std::to_string(number) + ".sst", file_options, &file, nullptr));
    ASSERT_OK(options.table_factory->NewTableReader(
        ReadOptions(), read, std::move(file), size, reader, false));
  };
  uint64_t size = 0;
  build_file(71, Key(0), "first", &size);
  std::unique_ptr<TableReader> reader;
  open_file(71, size, &reader);
  ASSERT_NE(nullptr, reader);
  ReadLookupContext query;
  std::string user;
  bool absent = false;
  for (unsigned i = 1; i < 1000; ++i) {
    query = ReadLookupContext{};  // each candidate is a different request key
    user = Key(i);
    if (!reader->MayContainLatestPoint(user, &query)) {
      absent = true;
      break;
    }
  }
  ASSERT_TRUE(absent);
  const auto old_identity = query.admitted_reader_id;
  ASSERT_NE(0U, old_identity);
  ASSERT_FALSE(query.admission);
  reader.reset();
  // Keep the SAME request and its old negative gate. The next reader owns
  // this key. Neither address recycling nor hash-context replacement may
  // make the previous admission apply to this different immutable SST.
  build_file(72, user, "second", &size);
  open_file(72, size, &reader);
  ASSERT_NE(nullptr, reader);
  ASSERT_TRUE(reader->MayContainLatestPoint(user, &query));
  ASSERT_NE(old_identity, query.admitted_reader_id);
  PinnableSlice value;
  SequenceNumber covering = 0;
  GetContext get(options.comparator, nullptr, nullptr, nullptr,
      GetContext::kNotFound, user, &value, nullptr, nullptr, nullptr, true,
      &covering, immutable.clock);
  get.SetRouteReadQuery(&query);
  ASSERT_OK(reader->Get(ReadOptions(),
      InternalKey(user, kMaxSequenceNumber, kValueTypeForSeek).Encode(), &get, nullptr));
  ASSERT_EQ(GetContext::kFound, get.State());
  ASSERT_EQ("second", value.ToString());
  TableReader::LatestPointResult result;
  PinnableSlice saved;
  ASSERT_OK(reader->GetLatestPoint(ReadOptions(), user, 100, &query, &saved, &result));
  ASSERT_EQ(TableReader::LatestPointResult::kValue, result);
  ASSERT_EQ("second", saved.ToString());
  class RejectHead : public ReadCallback {
   public:
    RejectHead() : ReadCallback(100) {}
    bool IsVisibleFullCheck(SequenceNumber) override { return false; }
  } reject;
  value.Reset();
  ASSERT_OK(reader->GetLatestPoint(ReadOptions(), user, 100, &query, &value,
                                   &result, &reject));
  EXPECT_EQ(TableReader::LatestPointResult::kNeedsFullReader, result);
  EXPECT_TRUE(value.empty());
  value.Reset();
  ASSERT_OK(reader->GetLatestPoint(ReadOptions(), user, 99, &query, &value, &result));
  EXPECT_EQ(TableReader::LatestPointResult::kNeedsFullReader, result);
  const auto before = table_options.counters->data_block_requests.load();
  ReadOptions cache_only;
  cache_only.read_tier = kBlockCacheTier;
  ASSERT_OK(reader->GetLatestPoint(cache_only, user, 100, &query, &value, &result));
  EXPECT_EQ(TableReader::LatestPointResult::kNeedsFullReader, result);
  EXPECT_EQ(before, table_options.counters->data_block_requests.load());
  std::unique_ptr<FSRandomRWFile> mutation;
  ASSERT_OK(immutable.fs->NewRandomRWFile(path + "-72.sst", file_options, &mutation, nullptr));
  const char bad = 127;
  ASSERT_OK(mutation->Write(0, Slice(&bad, 1), IOOptions(), nullptr));
  ASSERT_OK(mutation->Close(IOOptions(), nullptr));
  EXPECT_TRUE(reader->GetLatestPoint(ReadOptions(), user, 100, &query, &value, &result).IsCorruption());
  std::unique_ptr<FSWritableFile> truncated;
  ASSERT_OK(immutable.fs->NewWritableFile(path + "-72.sst", file_options, &truncated, nullptr));
  ASSERT_OK(truncated->Close(IOOptions(), nullptr));
  EXPECT_TRUE(reader->GetLatestPoint(ReadOptions(), user, 100, &query, &value, &result).IsCorruption());
  reader.reset();
  EXPECT_EQ("second", saved.ToString());  // owns value after scratch/reader expire
  for (uint64_t number : {71U, 72U})
    ASSERT_OK(immutable.fs->DeleteFile(path + "-" + std::to_string(number) + ".sst",
                                     IOOptions(), nullptr));
}

TEST(ReadTableTest, ManifestProtocolEmptyDatabaseMultiCfAndRollover) {
  const std::string path = test::PerThreadDBPath("route-read-manifest");
  Options options;
  options.create_if_missing = true;
  options.max_manifest_file_size = 1024;
  options.table_factory.reset(NewRouteReadTableFactory(TableOptions()));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  auto* versions = static_cast<DBImpl*>(db.get())->GetVersionSet();
  ASSERT_EQ(1U, versions->GetReadProtocolConfigs().size());
  std::string encoded;
  ASSERT_OK(EncodeReadProtocolConfig(0, *options.table_factory,
                                     *options.comparator, &encoded));
  ASSERT_EQ(encoded, versions->GetReadProtocolConfigs().at(0));
  VersionEdit edit, round_trip;
  edit.SetReadProtocolConfig(encoded);
  std::string wire;
  ASSERT_TRUE(edit.EncodeTo(&wire));
  ASSERT_OK(round_trip.DecodeFrom(wire));
  ASSERT_TRUE(round_trip.HasReadProtocolConfig());
  ASSERT_EQ(encoded, round_trip.GetReadProtocolConfig());
  db.reset();
  auto wrong_keys = TableOptions();
  wrong_keys.hash_keys[0] ^= 1;
  Options wrong = options;
  wrong.table_factory.reset(NewRouteReadTableFactory(wrong_keys));
  ASSERT_TRUE(DB::Open(wrong, path, &raw).IsInvalidArgument());
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ColumnFamilyHandle* alternate = nullptr;
  ColumnFamilyOptions cf_options(options);
  cf_options.table_factory.reset(NewRouteReadTableFactory(wrong_keys));
  ASSERT_OK(db->CreateColumnFamily(cf_options, "alternate", &alternate));
  versions = static_cast<DBImpl*>(db.get())->GetVersionSet();
  ASSERT_EQ(2U, versions->GetReadProtocolConfigs().size());
  std::string alternate_config;
  ASSERT_OK(EncodeReadProtocolConfig(alternate->GetID(), *cf_options.table_factory,
                                     *cf_options.comparator, &alternate_config));
  ASSERT_EQ(alternate_config, versions->GetReadProtocolConfigs().at(alternate->GetID()));
  const uint64_t first_manifest = versions->manifest_file_number();
  FlushOptions flush;
  flush.wait = true;
  for (unsigned generation = 0; generation < 8; ++generation) {
    ASSERT_OK(db->Put(WriteOptions(), Key(generation), "default"));
    ASSERT_OK(db->Put(WriteOptions(), alternate, Key(generation), "alternate"));
    ASSERT_OK(db->Flush(flush, {db->DefaultColumnFamily(), alternate}));
  }
  ASSERT_NE(first_manifest, versions->manifest_file_number());
  ASSERT_OK(db->DestroyColumnFamilyHandle(alternate));
  db.reset();
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DB::Open(DBOptions(options), path,
                     {{kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
                      {"alternate", cf_options}}, &handles, &raw));
  db.reset(raw);
  versions = static_cast<DBImpl*>(db.get())->GetVersionSet();
  ASSERT_EQ(encoded, versions->GetReadProtocolConfigs().at(handles[0]->GetID()));
  ASSERT_EQ(alternate_config, versions->GetReadProtocolConfigs().at(handles[1]->GetID()));
  for (unsigned i = 0; i < 8; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), handles[0], Key(i), &value));
    ASSERT_EQ("default", value);
    ASSERT_OK(db->Get(ReadOptions(), handles[1], Key(i), &value));
    ASSERT_EQ("alternate", value);
  }
  const auto dropped_id = handles[1]->GetID();
  std::unique_ptr<Iterator> pinned(db->NewIterator(ReadOptions(), handles[1]));
  pinned->SeekToFirst();
  ASSERT_TRUE(pinned->Valid());
  ASSERT_OK(db->DropColumnFamily(handles[1]));
  ASSERT_EQ(0U, versions->GetReadProtocolConfigs().count(dropped_id));
  // The live configuration is retired in the drop Version, while a reader
  // of the old Version can finish with its own immutable reader namespace.
  unsigned pinned_count = 0;
  for (; pinned->Valid(); pinned->Next()) {
    ASSERT_EQ("alternate", pinned->value().ToString());
    ++pinned_count;
  }
  ASSERT_OK(pinned->status());
  ASSERT_EQ(8U, pinned_count);
  pinned.reset();
  for (auto* handle : handles) ASSERT_OK(db->DestroyColumnFamilyHandle(handle));
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_EQ(1U, static_cast<DBImpl*>(db.get())->GetVersionSet()
                    ->GetReadProtocolConfigs().size());
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

TEST(ReadTableTest, OptionsSerializationAndConcurrentLatestSingleBlock) {
  const std::string path = test::PerThreadDBPath("route-read-concurrent");
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 8U << 20;
  const auto table_options = TableOptions();
  options.table_factory.reset(NewRouteReadTableFactory(table_options));
  ConfigOptions config;
  std::shared_ptr<TableFactory> decoded;
  ASSERT_OK(TableFactory::CreateFromString(
      config, options.table_factory->ToString(config), &decoded));
  const auto* decoded_options = decoded->GetOptions<RouteReadTableOptions>();
  ASSERT_NE(nullptr, decoded_options);
  EXPECT_EQ(table_options.hash_keys, decoded_options->hash_keys);
  EXPECT_EQ(table_options.prepared_columns, decoded_options->prepared_columns);
  EXPECT_EQ(table_options.block_size, decoded_options->block_size);
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  for (uint32_t i = 0; i < 2000; ++i)
    ASSERT_OK(db->Put(WriteOptions(), Key(i), std::string(1024, 'v')));
  FlushOptions flush;
  flush.wait = true;
  ASSERT_OK(db->Flush(flush));
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(1U, properties.size());
  const uint64_t before = table_options.counters->data_block_requests.load();
  std::atomic<unsigned> failures{0};
  std::vector<std::thread> readers;
  for (unsigned t = 0; t < 8; ++t)
    readers.emplace_back([&, t] {
      std::mt19937_64 random(t);
      for (unsigned i = 0; i < 5000; ++i) {
        std::string value;
        const auto status =
            db->Get(ReadOptions(), Key(random() % 2000), &value);
        if (!status.ok() || value != std::string(1024, 'v')) ++failures;
      }
    });
  for (auto& reader : readers) reader.join();
  ASSERT_EQ(0U, failures.load());
  EXPECT_EQ(before + 40000, table_options.counters->data_block_requests.load());
  std::vector<LiveFileMetaData> files;
  db->GetLiveFilesMetaData(&files);
  ASSERT_EQ(1U, files.size());
  // sst_dump selects the custom factory from magic/catalog; no CF options or
  // native block-based index/filter are needed to verify and scan the file.
  SstFileDumper dumper(Options(), path + files[0].name,
                        Temperature::kUnknown, 0, true, false, false,
                        EnvOptions(), true);
  ASSERT_OK(dumper.getStatus());
  ASSERT_OK(dumper.VerifyChecksum());
  ASSERT_OK(dumper.ReadSequential(false, 0, false, "", false, ""));
  ASSERT_EQ(2000U, dumper.GetReadNumber());
  // Nonmember AMQ candidates must not traverse continuation/data blocks.
  for (unsigned i = 2000; i < 22000; ++i) {
    const auto start = table_options.counters->data_block_requests.load();
    std::string value;
    ASSERT_TRUE(db->Get(ReadOptions(), Key(i), &value).IsNotFound());
    ASSERT_LE(table_options.counters->data_block_requests.load() - start, 1U);
  }
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}

#ifndef NDEBUG
TEST(ReadTableTest, CoefficientCollisionRescansFullKeysWithoutDataRewrite) {
  const auto table_options = TableOptions();
  const std::string path =
      test::PerThreadDBPath("route-read-coefficient-collision");
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.table_factory.reset(NewRouteReadTableFactory(table_options));
  ASSERT_OK(DestroyDB(path, options));
  DB* raw = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  for (uint32_t i = 0; i < 2000; ++i)
    ASSERT_OK(db->Put(WriteOptions(), Key(i), std::string(128, 'v')));
  unsigned called = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "RouteReadTableBuilder::Material", [&](void* argument) {
        if (++called <= 2) {
          auto* material = static_cast<uint64_t*>(argument);
          *material &= ~((uint64_t{1} << 48) - 1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  FlushOptions flush;
  flush.wait = true;
  const Status status = db->Flush(flush);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(status);
  ASSERT_GE(table_options.counters->coefficient_rescans.load(), 1U);
  ASSERT_GT(table_options.counters->build_data_bytes_read.load(), 0U);
  for (uint32_t i = 0; i < 2000; ++i) {
    const auto before = table_options.counters->data_block_requests.load();
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), Key(i), &value));
    ASSERT_EQ(std::string(128, 'v'), value);
    ASSERT_EQ(before + 1, table_options.counters->data_block_requests.load());
  }
  db.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  for (uint32_t i = 0; i < 2000; ++i) {
    std::string value;
    ASSERT_OK(db->Get(ReadOptions(), Key(i), &value));
    ASSERT_EQ(std::string(128, 'v'), value);
  }
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(1U, properties.size());
  ASSERT_EQ(0U, properties.begin()->second->index_size);
  db.reset();
  ASSERT_OK(DestroyDB(path, options));
}
#endif

TEST(ReadTableTest, CompressionAndBackupRestore) {
  const auto supported = GetSupportedCompressions();
  for (CompressionType compression : {kNoCompression, kLZ4Compression, kZSTD}) {
    if (std::find(supported.begin(), supported.end(), compression) ==
        supported.end()) {
      fprintf(stderr, "Compression case %u unavailable in this native build\n",
              static_cast<unsigned>(compression));
      continue;
    }
    const std::string path = test::PerThreadDBPath("route-read-backup-db");
    const std::string backup_path =
        test::PerThreadDBPath("route-read-backup-store");
    const std::string restore_path =
        test::PerThreadDBPath("route-read-backup-restore");
    Options options;
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.compression = compression;
    options.write_buffer_size = 8U << 20;
    options.table_factory.reset(NewRouteReadTableFactory(TableOptions()));
    ASSERT_OK(DestroyDB(path, options));
    ASSERT_OK(DestroyDB(restore_path, options));
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options, path, &raw));
    std::unique_ptr<DB> db(raw);
    for (uint32_t i = 0; i < 2000; ++i)
      ASSERT_OK(db->Put(WriteOptions(), Key(i), std::string(1024, 'v')));
    ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(),
                              Key(50), Key(100)));
    ASSERT_OK(db->Delete(WriteOptions(), Key(500)));
    FlushOptions flush;
    flush.wait = true;
    ASSERT_OK(db->Flush(flush));
    BackupEngine* raw_backup = nullptr;
    BackupEngineOptions backup_options(backup_path);
    backup_options.destroy_old_data = true;
    ASSERT_OK(BackupEngine::Open(Env::Default(), backup_options, &raw_backup));
    std::unique_ptr<BackupEngine> backup(raw_backup);
    ASSERT_OK(backup->CreateNewBackup(db.get()));
    ASSERT_OK(backup->VerifyBackup(1, true));
    ASSERT_OK(backup->RestoreDBFromLatestBackup(restore_path, restore_path));
    db.reset();
    ASSERT_OK(DB::Open(options, restore_path, &raw));
    db.reset(raw);
    for (uint32_t i = 0; i < 2000; ++i) {
      std::string value;
      const Status status = db->Get(ReadOptions(), Key(i), &value);
      if ((i >= 50 && i < 100) || i == 500)
        ASSERT_TRUE(status.IsNotFound());
      else {
        ASSERT_OK(status);
        ASSERT_EQ(std::string(1024, 'v'), value);
      }
    }
    ASSERT_OK(db->VerifyChecksum());
    db.reset();
    ASSERT_OK(DestroyDB(path, options));
    ASSERT_OK(DestroyDB(restore_path, options));
    // Backup artifacts are isolated test data; use the engine's lifecycle API.
    ASSERT_OK(backup->PurgeOldBackups(0));
  }
}

TEST(ReadTableTest, DatabaseVersionsRangesIterationAndReopen) {
  const std::string path = test::PerThreadDBPath("route-read-table");
  const std::string oracle_path = test::PerThreadDBPath("route-read-oracle");
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 8U << 20;
  const auto table_options = TableOptions();
  options.table_factory.reset(NewRouteReadTableFactory(table_options));
  ASSERT_OK(DestroyDB(path, options));
  Options oracle_options(options);
  BlockBasedTableOptions native;
  native.no_block_cache = true;
  native.cache_index_and_filter_blocks = false;
  oracle_options.table_factory.reset(NewBlockBasedTableFactory(native));
  ASSERT_OK(DestroyDB(oracle_path, oracle_options));
  DB *raw = nullptr, *raw_oracle = nullptr;
  ASSERT_OK(DB::Open(options, path, &raw));
  std::unique_ptr<DB> db(raw);
  ASSERT_OK(DB::Open(oracle_options, oracle_path, &raw_oracle));
  std::unique_ptr<DB> oracle(raw_oracle);
  auto put = [&](const std::string& key, const std::string& value) {
    ASSERT_OK(db->Put(WriteOptions(), key, value));
    ASSERT_OK(oracle->Put(WriteOptions(), key, value));
  };
  for (uint32_t i = 0; i < 600; ++i) put(Key(i), "value" + std::to_string(i));
  std::vector<const Snapshot*> snapshots, oracle_snapshots;
  // Keep all versions live to create a chain crossing many data blocks.
  for (unsigned i = 0; i < 120; ++i) {
    snapshots.push_back(db->GetSnapshot());
    oracle_snapshots.push_back(oracle->GetSnapshot());
    put(Key(128), std::string(1024, static_cast<char>(i)));
  }
  ASSERT_OK(db->DeleteRange(WriteOptions(), db->DefaultColumnFamily(), Key(50),
                            Key(75)));
  ASSERT_OK(oracle->DeleteRange(WriteOptions(), oracle->DefaultColumnFamily(),
                                Key(50), Key(75)));
  ASSERT_OK(db->Delete(WriteOptions(), Key(77)));
  ASSERT_OK(oracle->Delete(WriteOptions(), Key(77)));
  FlushOptions flush;
  flush.wait = true;
  ASSERT_OK(db->Flush(flush));
  ASSERT_OK(oracle->Flush(flush));
  auto compare_get = [&](const ReadOptions& a, const ReadOptions& b,
                         uint32_t i) {
    std::string actual, expected;
    const Status sa = db->Get(a, Key(i), &actual),
                 sb = oracle->Get(b, Key(i), &expected);
    EXPECT_EQ(sa.ToString(), sb.ToString()) << i;
    EXPECT_EQ(actual, expected) << i;
  };
  for (uint32_t i = 0; i < 650; ++i)
    compare_get(ReadOptions(), ReadOptions(), i);
  for (unsigned i = 0; i < snapshots.size(); ++i) {
    ReadOptions a, b;
    a.snapshot = snapshots[i];
    b.snapshot = oracle_snapshots[i];
    compare_get(a, b, 128);
    compare_get(a, b, 60);
    compare_get(a, b, 77);
  }
  const uint64_t before = table_options.counters->data_block_requests.load();
  std::string value;
  ASSERT_OK(db->Get(ReadOptions(), Key(128), &value));
  EXPECT_EQ(before + 1, table_options.counters->data_block_requests.load());
  auto compare_iterators = [&](const ReadOptions& a, const ReadOptions& b) {
    std::unique_ptr<Iterator> actual(db->NewIterator(a)),
        expected(oracle->NewIterator(b));
    actual->SeekToFirst();
    expected->SeekToFirst();
    for (; expected->Valid(); expected->Next(), actual->Next()) {
      ASSERT_TRUE(actual->Valid());
      ASSERT_EQ(actual->key(), expected->key());
      ASSERT_EQ(actual->value(), expected->value());
    }
    ASSERT_FALSE(actual->Valid());
    ASSERT_OK(actual->status());
    ASSERT_OK(expected->status());
    actual->SeekToLast();
    expected->SeekToLast();
    for (; expected->Valid(); expected->Prev(), actual->Prev()) {
      ASSERT_TRUE(actual->Valid()) << expected->key().ToString(true) << " "
                                   << actual->status().ToString();
      ASSERT_EQ(actual->key(), expected->key());
      ASSERT_EQ(actual->value(), expected->value());
    }
    ASSERT_FALSE(actual->Valid());
    ASSERT_OK(actual->status());
    for (uint32_t i = 0; i < 650; i += 7) {
      actual->Seek(Key(i));
      expected->Seek(Key(i));
      ASSERT_EQ(actual->Valid(), expected->Valid());
      if (actual->Valid()) {
        ASSERT_EQ(actual->key(), expected->key());
        ASSERT_EQ(actual->value(), expected->value());
      }
      actual->SeekForPrev(Key(i));
      expected->SeekForPrev(Key(i));
      ASSERT_EQ(actual->Valid(), expected->Valid());
      if (actual->Valid()) {
        ASSERT_EQ(actual->key(), expected->key());
        ASSERT_EQ(actual->value(), expected->value());
      }
    }
    ASSERT_OK(actual->status());
    ASSERT_OK(expected->status());
  };
  compare_iterators(ReadOptions(), ReadOptions());
  ReadOptions historic, oracle_historic;
  historic.snapshot = snapshots[30];
  oracle_historic.snapshot = oracle_snapshots[30];
  compare_iterators(historic, oracle_historic);
  std::vector<std::string> keys{Key(60), Key(77), Key(128), Key(650)}, actual,
      expected;
  std::vector<Slice> slices;
  for (const auto& key : keys) slices.emplace_back(key);
  const auto as = db->MultiGet(ReadOptions(), slices, &actual);
  const auto es = oracle->MultiGet(ReadOptions(), slices, &expected);
  ASSERT_EQ(actual, expected);
  for (size_t i = 0; i < as.size(); ++i)
    ASSERT_EQ(as[i].ToString(), es[i].ToString());
  ASSERT_OK(db->VerifyChecksum());
  TablePropertiesCollection properties;
  ASSERT_OK(db->GetPropertiesOfAllTables(&properties));
  ASSERT_EQ(1U, properties.size());
  EXPECT_EQ(0U, properties.begin()->second->index_size);
  EXPECT_EQ(0U, properties.begin()->second->filter_size);
  for (size_t i = 0; i < snapshots.size(); ++i) {
    db->ReleaseSnapshot(snapshots[i]);
    oracle->ReleaseSnapshot(oracle_snapshots[i]);
  }
  snapshots.clear();
  oracle_snapshots.clear();
  db.reset();
  oracle.reset();
  ASSERT_OK(DB::Open(options, path, &raw));
  db.reset(raw);
  ASSERT_OK(DB::Open(oracle_options, oracle_path, &raw_oracle));
  oracle.reset(raw_oracle);
  for (uint32_t i = 0; i < 650; ++i)
    compare_get(ReadOptions(), ReadOptions(), i);
  compare_iterators(ReadOptions(), ReadOptions());
  ASSERT_OK(db->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  for (uint32_t i = 0; i < 650; ++i)
    compare_get(ReadOptions(), ReadOptions(), i);
  db.reset();
  oracle.reset();
  ASSERT_OK(DestroyDB(path, options));
  ASSERT_OK(DestroyDB(oracle_path, oracle_options));
}

ReadHashProtocol Protocol(uint64_t seed) {
  std::mt19937_64 rng(seed);
  ReadHashProtocol protocol;
  protocol.cf_id = 7;
  std::array<uint64_t, 4> keys;
  for (auto& word : keys) word = rng();
  protocol.SetKeys(keys);
  return protocol;
}
std::string Key(uint64_t value) {
  std::string key(72, '\0');
  for (unsigned i = 0; i < 8; ++i)
    key[i] = static_cast<char>(value >> (56 - 8 * i));
  return key;
}
std::vector<uint64_t> Materials(const ReadHashProtocol& protocol,
                                uint32_t count) {
  std::vector<uint64_t> result;
  result.reserve(count);
  for (uint32_t i = 0; i < count; ++i)
    result.push_back(protocol.Hash(Slice(Key(i))).Pack48x16());
  return result;
}
void FixChecksum(std::string* data) {
  EncodeFixed32(&(*data)[data->size() - 4],
                crc32c::Value(data->data(), data->size() - 4));
}

TEST(ReadHashTest, PmacPublishedVectorsAndWideOutputMaterial) {
  const uint32_t lengths[] = {0, 3, 16, 20, 32, 34};
  const std::string tags[] = {
      std::string(
          "\x43\x99\x57\x2c\xd6\xea\x53\x41\xb8\xd3\x58\x76\xa7\x09\x8a\xf7",
          16),
      std::string(
          "\x25\x6b\xa5\x19\x3c\x1b\x99\x1b\x4d\xf0\xc5\x1f\x38\x8a\x9e\x27",
          16),
      std::string(
          "\xeb\xbd\x82\x2f\xa4\x58\xda\xf6\xdf\xda\xd7\xc2\x7d\xa7\x63\x38",
          16),
      std::string(
          "\x04\x12\xca\x15\x0b\xbf\x79\x05\x8d\x8c\x75\xa5\x8c\x99\x3f\x55",
          16),
      std::string(
          "\xe9\x7a\xc0\x4e\x9e\x5e\x33\x99\xce\x53\x55\xcd\x74\x07\xbc\x75",
          16),
      std::string(
          "\x5c\xba\x7d\x5e\xb2\x4f\x7c\x86\xcc\xc5\x46\x04\xe5\x3d\x55\x12",
          16),
  };
  std::string input(34, '\0');
  for (unsigned i = 0; i < input.size(); ++i) input[i] = static_cast<char>(i);
  for (unsigned i = 0; i < 6; ++i) {
    const auto tag =
        ReadAesPmac128(Slice(input.data(), lengths[i]), 0x0706050403020100ULL,
                       0x0f0e0d0c0b0a0908ULL);
    EXPECT_EQ(tags[i], std::string(reinterpret_cast<const char*>(tag.data()),
                                   tag.size()));
  }
  auto protocol = Protocol(197);
  std::mt19937_64 rng(89);
  for (unsigned length = 0; length < 600; ++length) {
    std::string key(length, '\0');
    for (auto& byte : key) byte = static_cast<char>(rng());
    if (length == 107) {
      ++protocol.cf_id;
      ++protocol.normalization_id;
    }
    std::string message;
    PutFixed32(&message, protocol.cf_id);
    PutFixed32(&message, protocol.normalization_id);
    PutFixed32(&message, 3);
    PutFixed32(&message, 0);
    message.append(key);
    const auto tag =
        ReadAesPmac128(Slice(message), protocol.keys()[0], protocol.keys()[1]);
    const auto material = protocol.Hash(Slice(key));
    EXPECT_EQ(material.coefficient,
              DecodeFixed64(reinterpret_cast<const char*>(tag.data())));
    EXPECT_EQ(material.guard,
              DecodeFixed64(reinterpret_cast<const char*>(tag.data() + 8)));
    EXPECT_EQ(static_cast<uint32_t>(material.coefficient), material.identity());
    EXPECT_EQ(material.guard & 65535, material.Pack48x16() >> 48);
  }
}

TEST(ReadHashTest, SharedContextsLookupNamespaceRotationAndRetirement) {
  const size_t initial = ReadHashProtocol::SharedContexts();
  uint64_t retired_id;
  ReadHashProtocol::LookupMemo memo;
  const std::string key = Key(97);
  {
    auto first = Protocol(772);
    auto second = Protocol(772);
    retired_id = first.context_id();
    ASSERT_EQ(first.context_id(), second.context_id());
    ASSERT_EQ(initial + 1, ReadHashProtocol::SharedContexts());
    const auto expected = first.Hash(key);
    const auto actual = first.HashForLookup(key, &memo);
    EXPECT_EQ(expected.coefficient, actual.coefficient);
    EXPECT_EQ(expected.guard, actual.guard);
    EXPECT_EQ(retired_id, memo.context_id);
    EXPECT_EQ(actual.coefficient, second.HashForLookup(key, &memo).coefficient);

    // Public namespace fields remain supported, including changes after
    // SetKeys. A shared AES schedule must never reuse a different CF's hash.
    ++second.cf_id;
    ++second.normalization_id;
    const auto other = second.HashForLookup(key, &memo);
    EXPECT_EQ(second.Hash(key).coefficient, other.coefficient);
    EXPECT_EQ(second.Hash(key).guard, other.guard);
    EXPECT_NE(expected.coefficient, other.coefficient);
    second.SetKeys(second.keys());
    EXPECT_NE(first.context_id(), second.context_id());
    EXPECT_EQ(other.coefficient, second.HashForLookup(key, &memo).coefficient);
    auto rotated = second.keys();
    ++rotated[0];
    second.SetKeys(rotated);
    EXPECT_NE(other.coefficient, second.HashForLookup(key, &memo).coefficient);
    EXPECT_EQ(second.Hash(key).guard, second.HashForLookup(key, &memo).guard);
    EXPECT_EQ(initial + 2, ReadHashProtocol::SharedContexts());
  }
  EXPECT_EQ(initial, ReadHashProtocol::SharedContexts());
  {
    auto replacement = Protocol(772);
    EXPECT_NE(retired_id, replacement.context_id());
    EXPECT_EQ(replacement.Hash(key).coefficient,
              replacement.HashForLookup(key, &memo).coefficient);
  }
  EXPECT_EQ(initial, ReadHashProtocol::SharedContexts());
}

TEST(ReadHashTest, ConcurrentContextSharingAndLastOwnerReplacement) {
  const size_t initial = ReadHashProtocol::SharedContexts();
  {
    auto pinned = Protocol(883);
    std::atomic<bool> correct{true};
    std::vector<std::thread> workers;
    for (uint32_t thread = 0; thread < 16; ++thread)
      workers.emplace_back([&, thread] {
        for (uint32_t round = 0; round < 200; ++round) {
          auto shared = Protocol(883);
          if (shared.context_id() != pinned.context_id()) correct = false;
          // Same few ephemeral namespaces race on final-owner destruction
          // and replacement; no weak row or context may accumulate.
          auto ephemeral = Protocol(900 + round % 3);
          ReadHashProtocol::LookupMemo lookup;
          const auto user = Key(round + thread * 200);
          const auto expected = ephemeral.Hash(user);
          const auto actual = ephemeral.HashForLookup(user, &lookup);
          if (expected.coefficient != actual.coefficient ||
              expected.guard != actual.guard)
            correct = false;
        }
      });
    for (auto& worker : workers) worker.join();
    ASSERT_TRUE(correct);
    EXPECT_EQ(initial + 1, ReadHashProtocol::SharedContexts());
  }
  EXPECT_EQ(initial, ReadHashProtocol::SharedContexts());
}

TEST(ReadAmqTest, AllWidthsNoFalseNegativesAndRoundTrip) {
  for (uint32_t count : {0U, 1U, 37U, 8192U, 65539U}) {
    const auto protocol = Protocol(count + 19);
    auto input = Materials(protocol, count);
    ReadAmq amq;
    ReadAmq::Options options;
    options.file_seed = count;
    ReadAmq::BuildStats stats;
    ASSERT_OK(amq.Build(input, options, &stats));
    std::string encoded;
    ASSERT_OK(amq.Encode(&encoded));
    EXPECT_EQ(stats.encoded_bytes, encoded.size());
    EXPECT_EQ(count, stats.members);
    for (uint8_t width : {1, 2, 3, 4, 9, 13, 14, 16}) {
      ReadAmq restored, resident;
      ASSERT_OK(restored.Decode(Slice(encoded), width));
      ASSERT_OK(amq.WithWidth(width, &resident));
      for (auto material : input) {
        ASSERT_TRUE(restored.MayContain(material));
        ASSERT_TRUE(resident.MayContain(material));
      }
      EXPECT_LE(resident.AllocatedBytes(), amq.AllocatedBytes());
    }
    EXPECT_EQ(count == 0 ? 0.0 : 1.0 / 8192, amq.EffectiveQ());
  }
}

TEST(ReadAmqTest, InputOrderDoesNotChangeEncodingOrCollisionRejection) {
  for (uint32_t count : {511U, 512U, 513U, 65539U}) {
    auto input = Materials(Protocol(count + 41), count);
    ReadAmq first, reversed;
    ReadAmq::Options options;
    options.file_seed = count;
    ReadAmq::BuildStats one, two;
    ASSERT_OK(first.Build(input, options, &one));
    std::reverse(input.begin(), input.end());
    ASSERT_OK(reversed.Build(input, options, &two));
    std::string a, b;
    ASSERT_OK(first.Encode(&a));
    ASSERT_OK(reversed.Encode(&b));
    ASSERT_EQ(a, b);
    ASSERT_EQ(one.attempts, two.attempts);
    for (const auto word : input) ASSERT_TRUE(reversed.MayContain(word));
    // Same coefficient with a different guard remains a collision even when
    // separated from the original by other groups or sorting passes.
    input.push_back(input.front() ^ UINT64_C(0xffff000000000000));
    ASSERT_TRUE(reversed.Build(std::move(input), options, &two).IsInvalidArgument());
    ASSERT_TRUE(two.coefficient_collision);
    ASSERT_EQ(count, reversed.members());
  }
}

TEST(ReadAmqTest, FullRankSeedSelectionDoesNotDependOnLabels) {
  auto a = Materials(Protocol(9), 100000);
  auto b = a;
  for (auto& material : b) material ^= 0xffff000000000000ULL;
  ReadAmq one, two;
  ReadAmq::BuildStats s1, s2;
  ReadAmq::Options options;
  ASSERT_OK(one.Build(std::move(a), options, &s1));
  ASSERT_OK(two.Build(std::move(b), options, &s2));
  EXPECT_EQ(s1.attempts, s2.attempts);
  EXPECT_EQ(s1.slots, s2.slots);
  std::string e1, e2;
  ASSERT_OK(one.Encode(&e1));
  ASSERT_OK(two.Encode(&e2));
  const uint32_t groups = DecodeFixed32(e1.data() + 32);
  size_t pos = 40;
  for (uint32_t i = 0; i < groups; ++i) {
    EXPECT_EQ(e1.substr(pos, 20), e2.substr(pos, 20));
    pos += 20 + DecodeFixed32(e1.data() + pos + 16);
  }
}

TEST(ReadAmqTest, CoefficientCollisionNeverMergesMembersOrPublishes) {
  ReadAmq amq;
  ReadAmq::BuildStats stats;
  ReadAmq::Options options;
  ASSERT_OK(amq.Build({0, uint64_t{1} << 48 | 1}, options, &stats));
  const auto before = amq.members();
  EXPECT_TRUE(amq.Build({17, (uint64_t{1} << 48) | 17}, options, &stats)
                  .IsInvalidArgument());
  EXPECT_EQ(before, amq.members());
  EXPECT_TRUE(amq.MayContain(0));  // identity/material zero is legitimate
  EXPECT_TRUE(amq.Build({17, 17}, options, &stats).IsInvalidArgument());
}

TEST(ReadAmqTest, MultipleSeedsFalsePositivesAndConcurrentQueries) {
  uint64_t false_positives = 0;
  constexpr uint32_t probes = 200000;
  for (uint64_t seed = 0; seed < 12; ++seed) {
    const auto protocol = Protocol(seed + 102);
    ReadAmq amq;
    ReadAmq::BuildStats stats;
    ReadAmq::Options options;
    options.file_seed = seed;
    ASSERT_OK(amq.Build(Materials(protocol, 32768), options, &stats));
    uint64_t counts[4] = {};
    std::vector<std::thread> workers;
    for (uint32_t worker = 0; worker < 4; ++worker) {
      workers.emplace_back([&, worker] {
        for (uint32_t i = worker; i < probes; i += 4) {
          if (amq.MayContain(
                  protocol.Hash(Slice(Key(i + 1000000))).Pack48x16()))
            ++counts[worker];
        }
      });
    }
    for (auto& worker : workers) worker.join();
    for (auto count : counts) false_positives += count;
  }
  // A broad regression band, not a substitute for the random-hash proof.
  EXPECT_GT(false_positives, 150U);
  EXPECT_LT(false_positives, 450U);
}

TEST(ReadAmqTest, FullSizeFixedCapacityConstructionCostDiagnostic) {
  for (uint64_t seed : {7, 29, 101}) {
    ReadAmq::Options options;
    options.file_seed = seed;
    options.active_columns = 14;
    const auto material = Materials(Protocol(seed), 32768);
    ReadAmq amq;
    ReadAmq::BuildStats stats;
    const auto start = std::chrono::steady_clock::now();
    const Status built = amq.Build(material, options, &stats);
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    fprintf(stderr, "AMQ_FIXED_CAPACITY seed=%llu members=%llu slots=%llu "
                    "attempts=%llu max_attempts=%u precheck_rejections=%u "
                    "encoded=%llu us=%lld status=%s\n",
            static_cast<unsigned long long>(seed),
            static_cast<unsigned long long>(stats.members),
            static_cast<unsigned long long>(stats.slots),
            static_cast<unsigned long long>(stats.attempts),
            stats.max_group_attempts, stats.precheck_rejections,
            static_cast<unsigned long long>(stats.encoded_bytes),
            static_cast<long long>(elapsed), built.ToString().c_str());
    ASSERT_OK(built);
    for (const auto word : material) ASSERT_TRUE(amq.MayContain(word));
    std::string bytes;
    ASSERT_OK(amq.Encode(&bytes));
    fprintf(stderr, "AMQ_FIXED_CAPACITY seed=%llu encoded_crc=%u\n",
            static_cast<unsigned long long>(seed),
            crc32c::Value(bytes.data(), bytes.size() - 4));
    ASSERT_OK(WriteStringToFile(
        Env::Default(), bytes,
        test::TmpDir() + "/amq-fixed-capacity-" + std::to_string(seed) + ".bin"));
    EncodeFixed32(&bytes[8], 0xffffffffU);
    FixChecksum(&bytes);
    ReadAmq rejected;
    ASSERT_FALSE(rejected.Decode(bytes, 14).ok());
  }
}

TEST(ReadAmqTest, CorruptionBoundsAndAtomicDecode) {
  ReadAmq amq;
  ReadAmq::BuildStats stats;
  ReadAmq::Options options;
  ASSERT_OK(amq.Build(Materials(Protocol(1), 1000), options, &stats));
  std::string encoded;
  ASSERT_OK(amq.Encode(&encoded));
  for (size_t length = 0; length < encoded.size(); ++length) {
    EXPECT_TRUE(amq.Decode(Slice(encoded.data(), length), 13).IsCorruption());
    EXPECT_EQ(1000U, amq.members());
  }
  for (size_t pos = 0; pos < encoded.size(); ++pos) {
    auto changed = encoded;
    changed[pos] ^= 1;
    EXPECT_TRUE(amq.Decode(Slice(changed), 13).IsCorruption());
  }
  for (size_t field : {12U, 32U, 36U, 48U, 52U, 56U}) {
    auto changed = encoded;
    EncodeFixed32(&changed[field], 0xffffffff);
    FixChecksum(&changed);
    EXPECT_TRUE(amq.Decode(Slice(changed), 13).IsCorruption());
  }
}

TEST(ReadSourceBudgetTest, CompleteFallbackBudgetAndPreparedBoundary) {
  ReadSourceBudget budget;
  ASSERT_OK(ComputeReadSourceBudget(35, 9, 16, &budget));
  EXPECT_EQ(13, budget.required_upper_columns);
  EXPECT_DOUBLE_EQ(35.0 / 8192, budget.latest_hit_extra_block_bound);
  EXPECT_DOUBLE_EQ(35.0 / 8192 + 1.0 / 512,
                   budget.negative_expected_blocks_bound);
  ASSERT_OK(ComputeReadSourceBudget(327, 9, 16, &budget));
  EXPECT_EQ(16, budget.required_upper_columns);
  EXPECT_TRUE(ComputeReadSourceBudget(328, 9, 16, &budget).IsTryAgain());
}

TEST(ReadHeadDirectoryTest, LongVersionChainsAndPureContinuationBlocks) {
  ReadHeadDirectory directory(BytewiseComparator());
  ASSERT_OK(directory.AddBlock({100, 4000}, true, Slice("a"), Slice("b")));
  ASSERT_OK(directory.AddBlock({4100, 4096}, false, Slice(), Slice()));
  ASSERT_OK(directory.AddBlock({8196, 3000}, false, Slice(), Slice()));
  ASSERT_OK(directory.AddBlock({11200, 4096}, true, Slice("c"), Slice("d")));
  ASSERT_OK(directory.Finish());
  uint32_t block;
  ASSERT_OK(directory.FindHeadBlock(Slice("b"), &block));
  EXPECT_EQ(0U, block);
  ASSERT_OK(directory.FindHeadBlock(Slice("c"), &block));
  EXPECT_EQ(3U, block);
  ReadHeadDirectory::Block physical;
  ASSERT_OK(directory.PhysicalBlock(3, &physical));
  EXPECT_EQ(11200U, physical.offset);
  EXPECT_EQ(4096U, physical.size);
  std::string encoded;
  ASSERT_OK(directory.Encode(&encoded));
  ReadHeadDirectory restored(BytewiseComparator());
  ASSERT_OK(restored.Decode(Slice(encoded)));
  ASSERT_OK(restored.FindHeadBlock(Slice("b"), &block));
  EXPECT_EQ(0U, block);
}

TEST(ReadHeadDirectoryTest, RandomizedVersionChainOracleAndNavigation) {
  std::mt19937_64 rng(91);
  std::vector<std::vector<uint64_t>> blocks(1);
  std::vector<uint32_t> oracle;
  for (uint64_t key = 0; key < 10000; ++key) {
    const uint32_t versions = key % 113 == 0 ? 700 : 1 + rng() % 5;
    for (uint32_t version = 0; version < versions; ++version) {
      if (blocks.back().size() == 37) blocks.emplace_back();
      if (version == 0)
        oracle.push_back(static_cast<uint32_t>(blocks.size() - 1));
      blocks.back().push_back(key);
    }
  }
  ReadHeadDirectory directory(BytewiseComparator());
  uint64_t previous = std::numeric_limits<uint64_t>::max();
  for (uint32_t i = 0; i < blocks.size(); ++i) {
    bool heads = false;
    uint64_t first = 0, last = 0;
    for (auto key : blocks[i]) {
      if (key != previous) {
        if (!heads) first = key;
        heads = true;
        last = key;
      }
      previous = key;
    }
    ASSERT_OK(directory.AddBlock({static_cast<uint64_t>(i) * 4103 + 15, 4099},
                                 heads, Slice(Key(first)), Slice(Key(last))));
  }
  ASSERT_OK(directory.Finish());
  std::string encoded;
  ASSERT_OK(directory.Encode(&encoded));
  ReadHeadDirectory restored(BytewiseComparator());
  ASSERT_OK(restored.Decode(Slice(encoded)));
  for (uint32_t key = 0; key < oracle.size(); ++key) {
    uint32_t block;
    ASSERT_OK(restored.FindHeadBlock(Slice(Key(key)), &block));
    EXPECT_EQ(oracle[key], block);
  }
  for (uint32_t i = 0; i < blocks.size(); ++i) {
    ReadHeadDirectory::Block physical;
    ASSERT_OK(restored.PhysicalBlock(i, &physical));
    EXPECT_EQ(static_cast<uint64_t>(i) * 4103 + 15, physical.offset);
    EXPECT_EQ(4099U, physical.size);
  }
}

TEST(ReadHeadDirectoryTest, EmptyInvalidAndDamagedEncodings) {
  ReadHeadDirectory directory(BytewiseComparator());
  EXPECT_TRUE(directory.AddBlock({0, 0}, true, Slice("a"), Slice("b"))
                  .IsInvalidArgument());
  EXPECT_TRUE(directory.AddBlock({0, 4096}, false, Slice(), Slice())
                  .IsInvalidArgument());
  ASSERT_OK(directory.Finish());
  std::string encoded;
  ASSERT_OK(directory.Encode(&encoded));
  ReadHeadDirectory restored(BytewiseComparator());
  ASSERT_OK(restored.Decode(Slice(encoded)));
  uint32_t block;
  EXPECT_TRUE(restored.FindHeadBlock(Slice("x"), &block).IsNotFound());
  ReadHeadDirectory populated(BytewiseComparator());
  for (uint32_t i = 0; i < 40; ++i) {
    ASSERT_OK(populated.AddBlock({static_cast<uint64_t>(i) * 4096, 4096}, true,
                                 Slice(Key(i * 2)), Slice(Key(i * 2 + 1))));
  }
  ASSERT_OK(populated.Finish());
  ASSERT_OK(populated.Encode(&encoded));
  for (size_t length = 0; length < encoded.size(); ++length) {
    EXPECT_TRUE(restored.Decode(Slice(encoded.data(), length)).IsCorruption());
  }
  for (size_t pos = 0; pos < encoded.size(); ++pos) {
    auto changed = encoded;
    changed[pos] ^= 1;
    EXPECT_TRUE(restored.Decode(Slice(changed)).IsCorruption());
  }
  for (size_t field : {12U, 16U, 20U}) {
    auto changed = encoded;
    EncodeFixed32(&changed[field], 0xffffffff);
    FixChecksum(&changed);
    EXPECT_TRUE(restored.Decode(Slice(changed)).IsCorruption());
  }
}

TEST(ReadHeadDirectoryTest, LiteralAndRunFencesWithExplicitDecodeLimit) {
  for (bool lower_fences : {false, true}) {
    ReadHeadDirectory directory(BytewiseComparator(), lower_fences);
    for (uint32_t i = 0; i < 80; ++i) {
      auto first = Key(i * 2), last = Key(i * 2 + 1);
      if (i % 2) {
        first.back() = 'x';
        last.back() = 'z';
      }
      ASSERT_OK(directory.AddBlock({i * 4096ULL, 4096}, true, Slice(first),
                                   Slice(last)));
    }
    ASSERT_OK(directory.Finish());
    std::string encoded;
    ASSERT_OK(directory.Encode(&encoded));
    ReadHeadDirectory restored(BytewiseComparator());
    EXPECT_TRUE(restored.Decode(Slice(encoded), 71).IsCorruption());
    ASSERT_OK(restored.Decode(Slice(encoded), 72));
    for (uint32_t i = 0; i < 160; ++i) {
      auto query = Key(i);
      if (i / 2 % 2) query.back() = i % 2 ? 'z' : 'x';
      uint32_t block;
      ASSERT_OK(restored.FindHeadBlock(Slice(query), &block));
      EXPECT_EQ(i / 2, block);
    }
  }
}

TEST(ReadHeadDirectoryTest, DenseHeadBoundsRoundTripAndNonTieBlockSelection) {
  for (uint32_t heads : {512U, 1024U, 4096U, 8192U}) {
    ReadHeadDirectory directory(BytewiseComparator(), false);
    const uint64_t step = UINT64_MAX / (uint64_t{heads} + 1);
    for (uint32_t i = 0; i < heads; ++i) {
      const auto user = Key(uint64_t{i} * step);
      ASSERT_OK(directory.AddBlock({uint64_t{i} * 4096, 4096}, true, user, user));
    }
    ASSERT_OK(directory.Finish());
    std::string bytes, reencoded;
    ASSERT_OK(directory.Encode(&bytes));
    ReadHeadDirectory decoded(BytewiseComparator());
    ASSERT_OK(decoded.Decode(bytes));
    ASSERT_OK(decoded.Encode(&reencoded));
    ASSERT_EQ(bytes, reencoded);
    for (uint32_t i = 0; i < heads; ++i) {
      for (uint64_t offset : {uint64_t{0}, step / 2}) {
        uint32_t block;
        ASSERT_OK(decoded.FindHeadBlock(Key(uint64_t{i} * step + offset), &block));
        ASSERT_EQ(i, block);
        ReadHeadDirectory::Block physical;
        ASSERT_OK(decoded.PhysicalBlock(block, &physical));
        ASSERT_EQ(uint64_t{i} * 4096, physical.offset);
        ASSERT_EQ(4096U, physical.size);
      }
    }
    uint32_t block;
    ASSERT_OK(decoded.FindHeadBlock(Slice(), &block));
    ASSERT_EQ(0U, block);
    ASSERT_OK(decoded.FindHeadBlock(Key(UINT64_MAX), &block));
    ASSERT_EQ(heads - 1, block);
    fprintf(stderr, "DIRECTORY_DENSE heads=%u encoded=%zu built_bytes=%zu decoded_bytes=%zu\n",
            heads, bytes.size(), directory.AllocatedBytes(), decoded.AllocatedBytes());
  }
}

TEST(ReadHeadDirectoryTest, PhysicalGeometryRoundTripAndRepresentationChanges) {
  for (unsigned mode = 0; mode < 5; ++mode) {
    ReadHeadDirectory directory(BytewiseComparator(), false);
    std::vector<ReadHeadDirectory::Block> expected;
    std::string physical, fences;
    uint64_t end = 0;
    for (uint32_t i = 0; i < 137; ++i) {
      const uint64_t gap = mode == 1 && i == 63 ? 11 : 0;
      const uint32_t size = mode >= 2 && i == 0 ? UINT32_MAX - (139 - mode) :
          1 + (mode < 2 ? (i * 71) % 8192 : 0);
      const bool heads = i % 3 == 0;
      const std::string user = Key(i);
      expected.push_back({end + gap, size});
      ASSERT_OK(directory.AddBlock(expected.back(), heads, user, user));
      PutVarint64(&physical, gap);
      PutVarint32(&physical, size);
      end += gap + size;
    }
    // Modes straddle exactly UINT32_MAX; sparse chain-head IDs remain intact.
    ASSERT_OK(directory.Finish());
    std::string encoded, reencoded;
    ASSERT_OK(directory.Encode(&encoded));
    Slice sections(encoded.data() + 24, encoded.size() - 28), name, actual;
    ASSERT_TRUE(GetLengthPrefixedSlice(&sections, &name));
    ASSERT_TRUE(GetLengthPrefixedSlice(&sections, &actual));
    ASSERT_EQ(physical, actual.ToString());
    ReadHeadDirectory decoded(BytewiseComparator());
    ASSERT_OK(decoded.Decode(encoded));
    ASSERT_OK(decoded.Encode(&reencoded));
    ASSERT_EQ(encoded, reencoded);
    // Copy/move owners may outlive the original encoded input and directory.
    ReadHeadDirectory copy = decoded;
    ReadHeadDirectory moved = std::move(copy);
    encoded.clear();
    for (auto* owner : {&directory, &decoded, &moved}) {
      for (uint32_t i = 0; i < expected.size(); ++i) {
        ReadHeadDirectory::Block block;
        ASSERT_OK(owner->PhysicalBlock(i, &block));
        ASSERT_EQ(expected[i].offset, block.offset);
        ASSERT_EQ(expected[i].size, block.size);
        if (i % 3 == 0) {
          uint32_t id;
          ASSERT_OK(owner->FindHeadBlock(Key(i), &id));
          ASSERT_EQ(i, id);
        }
      }
      ReadHeadDirectory::Block block;
      EXPECT_TRUE(owner->PhysicalBlock(137, &block).IsInvalidArgument());
      EXPECT_TRUE(owner->PhysicalBlock(0, nullptr).IsInvalidArgument());
    }
    // Decode replaces both kinds of representation, including their flags.
    ReadHeadDirectory replacement(BytewiseComparator());
    ASSERT_OK(replacement.AddBlock({19, 7}, true, "a", "a"));
    ASSERT_OK(replacement.Finish());
    ASSERT_OK(replacement.Encode(&encoded));
    ASSERT_OK(decoded.Decode(encoded));
    ReadHeadDirectory::Block block;
    ASSERT_OK(decoded.PhysicalBlock(0, &block));
    ASSERT_EQ(19U, block.offset);
    ASSERT_EQ(7U, block.size);
    ASSERT_OK(decoded.Decode(reencoded));
    ASSERT_OK(decoded.PhysicalBlock(136, &block));
    ASSERT_EQ(expected.back().offset, block.offset);
    ASSERT_EQ(expected.back().size, block.size);
  }
}

TEST(ReadHeadDirectoryTest, ResidentPrefixBoundsSkewTiesAndUint64Extremes) {
  std::vector<std::pair<uint64_t, uint64_t>> values{{0, 0}, {1, 0}};
  for (uint64_t i = 0; i < 1200; ++i)
    values.emplace_back((uint64_t{1} << 63) + (i / 3) * 4096, i % 3);
  values.emplace_back(UINT64_MAX - 1, 0);
  values.emplace_back(UINT64_MAX, 0);
  const auto key = [](uint64_t prefix, uint64_t tail) {
    std::string result(32, '\0');
    result[0] = 'm';
    for (unsigned j = 0; j < 8; ++j) {
      result[8 + j] = static_cast<char>(prefix >> (56 - 8 * j));
      result[16 + j] = static_cast<char>(tail >> (56 - 8 * j));
    }
    return result;
  };
  for (bool lower_fences : {false, true}) {
    for (bool continuations : {false, true}) {
    ReadHeadDirectory directory(BytewiseComparator(), lower_fences);
    std::vector<uint32_t> physical_ids;
    uint32_t next_block = 0;
    for (uint32_t i = 0; i < values.size(); ++i) {
      const auto member = key(values[i].first, values[i].second);
      physical_ids.push_back(next_block);
      ASSERT_OK(directory.AddBlock({uint64_t{next_block++} * 4096, 4096}, true,
                                    Slice(member), Slice(member)));
      if (continuations && i % 3 == 0) {
        ASSERT_OK(directory.AddBlock({uint64_t{next_block++} * 4096, 4096},
                                      false, Slice(), Slice()));
      }
    }
    ASSERT_OK(directory.Finish());
    std::string bytes;
    ASSERT_OK(directory.Encode(&bytes));
    ReadHeadDirectory decoded(BytewiseComparator());
    ASSERT_OK(decoded.Decode(bytes));
    for (uint32_t i = 0; i < values.size(); ++i) {
      const auto member = key(values[i].first, values[i].second);
      uint32_t block;
      ASSERT_OK(decoded.FindHeadBlock(member, &block));
      ASSERT_EQ(physical_ids[i], block);
    }
    uint32_t block;
    ASSERT_OK(decoded.FindHeadBlock(Slice(), &block));
    ASSERT_EQ(0U, block);
    ASSERT_OK(decoded.FindHeadBlock(key(UINT64_MAX, UINT64_MAX), &block));
    ASSERT_EQ(physical_ids.back(), block);
    // Non-ties use the numeric prefix fast path, including head IDs that
    // differ from their ordinals because of pure continuation blocks.
    for (uint32_t i = 2; i + 2 < values.size(); i += 3) {
      ASSERT_OK(decoded.FindHeadBlock(key(values[i].first + 1, 0), &block));
      ASSERT_EQ(physical_ids[i + 2], block);
    }
    }
  }
}

TEST(ReadCapsuleTest, ScopedPresenceZeroIdentityAndStreamingRoundTrip) {
  ReadCapsuleBinding binding;
  binding.cf_id = 9;
  binding.file_number = 71;
  binding.hash_protocol_generation = 3;
  binding.logical_level = 2;
  binding.logical_partition = 5;
  binding.fifo_lineage = 110;
  ReadCapsuleBuilder builder;
  std::set<std::pair<uint32_t, uint32_t>> expected;
  std::mt19937_64 rng(771);
  for (unsigned i = 0; i < 50000; ++i) {
    const uint32_t scope = static_cast<uint32_t>(rng() % 4096);
    const uint32_t identity = static_cast<uint32_t>(rng() % 3333);
    ASSERT_OK(builder.Add(scope, identity));
    ASSERT_OK(builder.Add(scope, identity));
    expected.emplace(scope, identity);
  }
  for (uint32_t scope : {0U, 1U, 4095U}) {
    ASSERT_OK(builder.Add(scope, 0));
    expected.emplace(scope, 0);
  }
  EXPECT_EQ(expected.size(), builder.identities());
  const auto allocated = builder.AllocatedBytes();
  std::string encoded;
  ASSERT_OK(builder.Finish(binding, &encoded));
  EXPECT_LE(encoded.size(), expected.size() * 4 + 4096 * 7 + 108);
  EXPECT_GT(builder.PeakOwnedBytes(), allocated);
  EXPECT_LT(builder.AllocatedBytes(), allocated);
  ReadCapsuleView view;
  EXPECT_FALSE(view.point_complete());
  EXPECT_FALSE(view.Covers(0));
  ASSERT_OK(view.Decode(Slice(encoded), binding));
  EXPECT_TRUE(view.point_complete());
  EXPECT_TRUE(view.range_complete());
  EXPECT_EQ(expected.size(), view.identities());
  std::set<std::pair<uint32_t, uint32_t>> recovered;
  ASSERT_OK(view.Visit([&](uint32_t scope, const Slice& points) {
    for (size_t offset = 0; offset < points.size(); offset += 4) {
      EXPECT_TRUE(
          recovered.emplace(scope, DecodeFixed32(points.data() + offset))
              .second);
    }
    return Status::OK();
  }));
  EXPECT_EQ(expected, recovered);
}

TEST(ReadCapsuleTest, CompleteEmptyIncompleteRangeAndBindingFailures) {
  ReadCapsuleBinding binding;
  binding.coverage_begin = 100;
  binding.coverage_count = 8;
  ReadCapsuleBuilder builder;
  std::string encoded;
  ASSERT_OK(builder.Finish(binding, &encoded));
  EXPECT_EQ(108U, encoded.size());
  ReadCapsuleView view;
  ASSERT_OK(view.Decode(Slice(encoded), binding));
  EXPECT_TRUE(view.point_complete());
  EXPECT_TRUE(view.range_complete());
  EXPECT_TRUE(view.Covers(100));
  EXPECT_TRUE(view.Covers(107));
  EXPECT_FALSE(view.Covers(108));
  EXPECT_EQ(0U, view.identities());
  bool visited = false;
  ASSERT_OK(view.Visit([&](uint32_t, const Slice&) {
    visited = true;
    return Status::OK();
  }));
  EXPECT_FALSE(visited);
  binding.point_complete = false;
  binding.range_complete = false;
  ASSERT_OK(builder.Finish(binding, &encoded));
  ASSERT_OK(view.Decode(Slice(encoded), binding));
  EXPECT_FALSE(view.point_complete());
  EXPECT_FALSE(view.range_complete());
  binding.range_offset = 112;
  binding.range_length = 231;
  binding.range_checksum = 17;
  ASSERT_OK(builder.Add(100, 0));
  ASSERT_OK(builder.Add(107, 1));
  ASSERT_OK(builder.Finish(binding, &encoded));
  ASSERT_OK(view.Decode(Slice(encoded), binding));
  auto wrong = binding;
  ++wrong.file_number;
  EXPECT_TRUE(view.Decode(Slice(encoded), wrong).IsCorruption());
  wrong = binding;
  ++wrong.hash_protocol_generation;
  EXPECT_TRUE(view.Decode(Slice(encoded), wrong).IsCorruption());
  wrong = binding;
  ++wrong.logical_partition;
  EXPECT_TRUE(view.Decode(Slice(encoded), wrong).IsCorruption());
  wrong = binding;
  ++wrong.range_checksum;
  EXPECT_TRUE(view.Decode(Slice(encoded), wrong).IsCorruption());
  for (size_t length = 0; length < encoded.size(); ++length) {
    EXPECT_TRUE(
        view.Decode(Slice(encoded.data(), length), binding).IsCorruption());
  }
  for (size_t pos = 0; pos < encoded.size(); ++pos) {
    auto changed = encoded;
    changed[pos] ^= 1;
    EXPECT_TRUE(view.Decode(Slice(changed), binding).IsCorruption());
  }
  for (size_t field : {12U, 60U, 64U, 68U, 72U, 96U}) {
    auto changed = encoded;
    EncodeFixed32(&changed[field], 0xffffffff);
    FixChecksum(&changed);
    EXPECT_TRUE(view.Decode(Slice(changed), binding).IsCorruption());
  }
  ASSERT_OK(builder.Add(99, 17));
  EXPECT_TRUE(builder.Finish(binding, &encoded).IsInvalidArgument());
  EXPECT_TRUE(builder.Add(4096, 0).IsInvalidArgument());
}
#ifdef OS_LINUX
size_t OpenFdCount() {
  DIR* dir = opendir("/proc/self/fd");
  EXPECT_NE(nullptr, dir);
  if (!dir) return 0;
  size_t count = 0;
  while (const auto* entry = readdir(dir))
    if (entry->d_name[0] != '.') ++count;
  closedir(dir);
  return count;
}

TEST(ReadFileStreamsTest, ParallelBytesPinnedInodeTruncationAndBoundedLifetime) {
  auto fs = FileSystem::Default();
  const std::string path = test::PerThreadDBPath("route-file-streams");
  const size_t baseline = OpenFdCount();
  std::string bytes(32768, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i * 17);
  auto write = [&](const std::string& contents) {
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(fs->NewWritableFile(path, FileOptions(), &file, nullptr));
    ASSERT_OK(file->Append(contents, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
  };
  write(bytes);
  std::unique_ptr<FSRandomAccessFile> file;
  ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &file, nullptr));
  const size_t unprepared_memory = file->IndependentReadsMemoryUsage();
  ASSERT_OK(file->PrepareIndependentReads(FSRandomAccessFile::kRandom));
  ASSERT_EQ(baseline + 8, OpenFdCount());
  EXPECT_GT(file->IndependentReadsMemoryUsage(), unprepared_memory);
  fprintf(stderr, "independent_read_ownership empty=%zu prepared=%zu extra_fds=7\n",
          unprepared_memory, file->IndependentReadsMemoryUsage());
  // Idempotent preparation does not create another pool.
  ASSERT_OK(file->PrepareIndependentReads(FSRandomAccessFile::kRandom));
  EXPECT_EQ(baseline + 8, OpenFdCount());
  std::atomic<unsigned> failures{0};
  std::vector<std::thread> threads;
  for (unsigned t = 0; t < 8; ++t) threads.emplace_back([&, t] {
    for (unsigned i = 0; i < 1000; ++i) {
      const size_t offset = ((i * 13 + t) % 8) * 4096;
      char scratch[4096];
      Slice result;
      const auto s = file->Read(offset, sizeof(scratch), IOOptions(), &result,
                                scratch, nullptr);
      if (!s.ok() || result != Slice(bytes.data() + offset, 4096)) ++failures;
    }
  });
  for (auto& thread : threads) thread.join();
  ASSERT_EQ(0U, failures.load());
  ASSERT_OK(fs->RenameFile(path, path + "-old", IOOptions(), nullptr));
  write("replacement");
  // Every stream still uses the original inode after pathname replacement.
  threads.clear();
  for (unsigned t = 0; t < 8; ++t) threads.emplace_back([&] {
    char scratch[64];
    Slice result;
    const auto s = file->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr);
    if (!s.ok() || result != Slice(bytes.data(), sizeof(scratch))) ++failures;
  });
  for (auto& thread : threads) thread.join();
  ASSERT_EQ(0U, failures.load());
  ASSERT_EQ(0, truncate((path + "-old").c_str(), 12));
  char scratch[64];
  Slice result;
  ASSERT_OK(file->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr));
  EXPECT_EQ(Slice(bytes.data(), 12), result);
  EXPECT_FALSE(file->Read(UINT64_MAX, 1, IOOptions(), &result, scratch, nullptr).ok());
  file.reset();
  EXPECT_EQ(baseline, OpenFdCount());
  ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &file, nullptr));
  ASSERT_OK(file->PrepareIndependentReads(FSRandomAccessFile::kNormal));
  ASSERT_OK(file->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr));
  EXPECT_EQ("replacement", result.ToString());
  file.reset();
  ASSERT_OK(fs->DeleteFile(path, IOOptions(), nullptr));
  ASSERT_OK(fs->DeleteFile(path + "-old", IOOptions(), nullptr));
  EXPECT_EQ(baseline, OpenFdCount());
}

TEST(ReadFileStreamsTest, ReplacementDeclinesAndGlobalBudgetIsReleased) {
  auto fs = FileSystem::Default();
  const std::string path = test::PerThreadDBPath("route-file-stream-budget");
  const size_t baseline = OpenFdCount();
  auto write = [&](const std::string& contents) {
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(fs->NewWritableFile(path, FileOptions(), &file, nullptr));
    ASSERT_OK(file->Append(contents, IOOptions(), nullptr));
    ASSERT_OK(file->Close(IOOptions(), nullptr));
  };
  write("old");
  std::unique_ptr<FSRandomAccessFile> old;
  ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &old, nullptr));
  ASSERT_OK(fs->RenameFile(path, path + "-old", IOOptions(), nullptr));
  write("new");
  EXPECT_TRUE(old->PrepareIndependentReads(FSRandomAccessFile::kNormal).IsCorruption());
  EXPECT_EQ(baseline + 1, OpenFdCount());
  char scratch[64];
  Slice result;
  ASSERT_OK(old->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr));
  EXPECT_EQ("old", result.ToString());
  old.reset();
  std::vector<std::unique_ptr<FSRandomAccessFile>> owners;
  unsigned prepared = 0;
  for (unsigned i = 0; i < 40; ++i) {
    std::unique_ptr<FSRandomAccessFile> file;
    ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &file, nullptr));
    const auto s = file->PrepareIndependentReads(FSRandomAccessFile::kNormal);
    if (s.ok()) ++prepared;
    else EXPECT_TRUE(s.IsNotSupported());
    ASSERT_OK(file->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr));
    EXPECT_EQ("new", result.ToString());
    owners.push_back(std::move(file));
  }
  EXPECT_GT(prepared, 0U);
  EXPECT_LE(prepared * 7, 256U);
  EXPECT_EQ(baseline + owners.size() + prepared * 7, OpenFdCount());
  owners.clear();
  EXPECT_EQ(baseline, OpenFdCount());
  ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &old, nullptr));
  ASSERT_OK(old->PrepareIndependentReads(FSRandomAccessFile::kNormal));
  old.reset();
  ASSERT_OK(fs->DeleteFile(path, IOOptions(), nullptr));
  ASSERT_OK(fs->DeleteFile(path + "-old", IOOptions(), nullptr));
  EXPECT_EQ(baseline, OpenFdCount());
}

#ifndef NDEBUG
TEST(ReadFileStreamsTest, PartialOpenFailureClosesAllPreparedHandles) {
  auto fs = FileSystem::Default();
  const std::string path = test::PerThreadDBPath("route-file-stream-fail");
  std::unique_ptr<FSWritableFile> writer;
  ASSERT_OK(fs->NewWritableFile(path, FileOptions(), &writer, nullptr));
  ASSERT_OK(writer->Append("bytes", IOOptions(), nullptr));
  ASSERT_OK(writer->Close(IOOptions(), nullptr));
  writer.reset();
  const size_t baseline = OpenFdCount();
  std::unique_ptr<FSRandomAccessFile> file;
  ASSERT_OK(fs->NewRandomAccessFile(path, FileOptions(), &file, nullptr));
  unsigned opened = 0;
  SyncPoint::GetInstance()->SetCallBack("PosixRandomAccessFile::IndependentOpen", [&](void* arg) {
    if (++opened == 4) {
      auto* fd = static_cast<int*>(arg);
      ASSERT_GE(*fd, 0);
      close(*fd);
      *fd = -1;
      errno = EMFILE;
    }
  });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto failure = file->PrepareIndependentReads(FSRandomAccessFile::kNormal);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_FALSE(failure.ok());
  EXPECT_EQ(4U, opened);
  EXPECT_EQ(baseline + 1, OpenFdCount());
  char scratch[64];
  Slice result;
  ASSERT_OK(file->Read(0, sizeof(scratch), IOOptions(), &result, scratch, nullptr));
  EXPECT_EQ("bytes", result.ToString());
  ASSERT_OK(file->PrepareIndependentReads(FSRandomAccessFile::kNormal));
  EXPECT_EQ(baseline + 8, OpenFdCount());
  file.reset();
  EXPECT_EQ(baseline, OpenFdCount());
  ASSERT_OK(fs->DeleteFile(path, IOOptions(), nullptr));
}
#endif
#endif
}  // namespace
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
