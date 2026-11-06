//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <memory>
#include <string>

#include "db/db_test_util.h"
#include "db/memtable.h"
#include "db/range_del_aggregator.h"
#include "port/stack_trace.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/slice_transform.h"
#include "table/scoped_arena_iterator.h"
#include "test_util/sync_point.h"
#include "util/scope_guard.h"

namespace ROCKSDB_NAMESPACE {

class DBMemTableTest : public DBTestBase {
 public:
  DBMemTableTest() : DBTestBase("db_memtable_test", /*env_do_fsync=*/true) {}
};

TEST_F(DBMemTableTest, TargetCfBloomReuseAndShortSeekDifferential) {
  for (bool concurrent : {false, true}) {
    for (unsigned prefix_kind : {0U, 1U, 2U}) {
      SCOPED_TRACE(concurrent);
      SCOPED_TRACE(prefix_kind);
      Options options;
      options.write_buffer_size = 1U << 20;
      options.memtable_prefix_bloom_size_ratio = 0.1;
      options.memtable_whole_key_filtering = true;
      if (prefix_kind == 0) options.prefix_extractor.reset(NewNoopTransform());
      if (prefix_kind == 1)
        options.prefix_extractor.reset(NewCappedPrefixTransform(4));
      InternalKeyComparator comparator(BytewiseComparator());
      ImmutableOptions immutable(options);
      WriteBufferManager manager(0);
      std::unique_ptr<MemTable> original(new MemTable(
          comparator, immutable, MutableCFOptions(options), &manager,
          kMaxSequenceNumber, 1, false));
      std::unique_ptr<MemTable> candidate(new MemTable(
          comparator, immutable, MutableCFOptions(options), &manager,
          kMaxSequenceNumber, 1, true));
      std::vector<std::string> keys;
      // Internal key sizes 59/60 straddle the stack-encoding boundary. The
      // longer cases also cover multi-byte length prefixes and heap fallback.
      for (size_t length : {0U, 1U, 15U, 23U, 31U, 50U, 51U, 52U,
                            119U, 120U, 127U, 128U, 512U})
        keys.emplace_back(length, 'k');
      SequenceNumber seq = 10;
      MemTablePostProcessInfo original_post, candidate_post;
      for (const auto& key : keys) {
        const auto value = "value-" + std::to_string(seq);
        ASSERT_OK(original->Add(seq, kTypeValue, key, value, nullptr,
                                concurrent,
                                concurrent ? &original_post : nullptr));
        ASSERT_OK(candidate->Add(seq++, kTypeValue, key, value, nullptr,
                                 concurrent,
                                 concurrent ? &candidate_post : nullptr));
      }
      if (concurrent) {
        original->BatchPostProcess(original_post);
        candidate->BatchPostProcess(candidate_post);
      }
      ReadOptions read;
      Arena original_arena, candidate_arena;
      ScopedArenaIterator original_iter(original->NewIterator(read, &original_arena));
      ScopedArenaIterator candidate_iter(candidate->NewIterator(read, &candidate_arena));
      seq = 10;
      for (const auto& key : keys) {
        for (auto* mem : {original.get(), candidate.get()}) {
          std::string value;
          Status status;
          MergeContext merge;
          SequenceNumber covering = 0;
          ASSERT_TRUE(mem->Get(LookupKey(key, kMaxSequenceNumber), &value,
                              nullptr, nullptr, &status, &merge, &covering,
                              read, false));
          ASSERT_OK(status);
          ASSERT_EQ("value-" + std::to_string(seq), value);
        }
        InternalKey target(key, kMaxSequenceNumber, kValueTypeForSeek);
        original_iter->Seek(target.Encode());
        candidate_iter->Seek(target.Encode());
        ASSERT_TRUE(original_iter->Valid());
        ASSERT_TRUE(candidate_iter->Valid());
        ASSERT_EQ(original_iter->key(), candidate_iter->key());
        ASSERT_EQ(original_iter->value(), candidate_iter->value());
        ASSERT_EQ(key, ExtractUserKey(candidate_iter->key()));
        ++seq;
      }
      for (auto* mem : {original.get(), candidate.get()}) {
        std::string value;
        Status status;
        MergeContext merge;
        SequenceNumber covering = 0;
        ASSERT_FALSE(mem->Get(LookupKey("absent", kMaxSequenceNumber), &value,
                             nullptr, nullptr, &status, &merge, &covering,
                             read, false));
        ASSERT_OK(status);
      }
    }
  }
}

TEST_F(DBMemTableTest, AppendSeekHintPreservesComparatorVersionsAndRangeTable) {
  class CaseFoldComparator : public Comparator {
   public:
    const char* Name() const override { return "AppendHintCaseFold"; }
    int Compare(const Slice& a, const Slice& b) const override {
      const auto fold = [](unsigned char c) {
        return c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c;
      };
      for (size_t i = 0; i < std::min(a.size(), b.size()); ++i) {
        const int delta = fold(a[i]) - fold(b[i]);
        if (delta != 0) return delta;
      }
      return a.size() == b.size() ? 0 : (a.size() < b.size() ? -1 : 1);
    }
    void FindShortestSeparator(std::string*, const Slice&) const override {}
    void FindShortSuccessor(std::string*) const override {}
  } folded;
  for (const Comparator* user_cmp :
       {BytewiseComparator(), static_cast<const Comparator*>(&folded)}) {
    for (bool concurrent : {false, true}) {
      for (size_t lookahead : {0U, 4U}) {
        SCOPED_TRACE(user_cmp->Name());
        SCOPED_TRACE(concurrent);
        SCOPED_TRACE(lookahead);
        Options options;
        options.comparator = user_cmp;
        options.memtable_factory = std::make_shared<SkipListFactory>(lookahead);
        options.memtable_protection_bytes_per_key = 8;
        InternalKeyComparator comparator(user_cmp);
        ImmutableOptions immutable(options);
        WriteBufferManager manager(0);
        std::unique_ptr<MemTable> baseline(new MemTable(
            comparator, immutable, MutableCFOptions(options), &manager,
            kMaxSequenceNumber, 1, false, true));
        std::unique_ptr<MemTable> candidate(new MemTable(
            comparator, immutable, MutableCFOptions(options), &manager,
            kMaxSequenceNumber, 1, true, true));
        size_t hints = 0;
        SyncPoint::GetInstance()->SetCallBack(
            "MemTableIterator::AppendSeekHint", [&](void*) { ++hints; });
        SyncPoint::GetInstance()->EnableProcessing();
        auto cleanup = MakeScopeGuard([&] {
          SyncPoint::GetInstance()->DisableProcessing();
          SyncPoint::GetInstance()->ClearAllCallBacks();
        });
        const std::vector<std::string> inserted{
            "a", "z", "b", "A", "Y", "z", "y", std::string(100, 'x')};
        std::vector<std::string> probes = inserted;
        probes.insert(probes.end(), {"", "c", "zz", "Z", std::string(200, 'z')});
        SequenceNumber seq = 1;
        for (const auto& key : inserted) {
          const auto value = "v" + std::to_string(seq);
          const ValueType type = seq == 6 ? kTypeDeletion : kTypeValue;
          for (auto* mem : {baseline.get(), candidate.get()}) {
            MemTablePostProcessInfo post;
            ASSERT_OK(mem->Add(seq, type, key, value, nullptr, concurrent,
                               concurrent ? &post : nullptr));
            if (concurrent) mem->BatchPostProcess(post);
          }
          ++seq;
          ReadOptions read;
          Arena original_arena, candidate_arena;
          ScopedArenaIterator original(baseline->NewIterator(read, &original_arena, true));
          ScopedArenaIterator actual(candidate->NewIterator(read, &candidate_arena, true));
          for (const auto& probe : probes) {
            for (SequenceNumber seek_seq : {kMaxSequenceNumber, SequenceNumber{1}}) {
              InternalKey seek(probe, seek_seq, kValueTypeForSeek);
              const size_t before = hints;
              original->Seek(seek.Encode());
              ASSERT_EQ(hints, before);
              actual->Seek(seek.Encode());
              for (unsigned next = 0; next < 3; ++next) {
                ASSERT_EQ(original->Valid(), actual->Valid());
                ASSERT_OK(actual->status());
                if (!original->Valid()) break;
                ASSERT_EQ(original->key(), actual->key());
                ASSERT_EQ(original->value(), actual->value());
                original->Next();
                actual->Next();
              }
              original->SeekForPrev(seek.Encode());
              actual->SeekForPrev(seek.Encode());
              ASSERT_EQ(original->Valid(), actual->Valid());
              if (original->Valid()) {
                ASSERT_EQ(original->key(), actual->key());
              }
              ASSERT_OK(actual->status());
            }
          }
        }
        ASSERT_EQ(lookahead == 0, hints != 0);
        // The point hint belongs to table_, never to range_del_table_.
        ASSERT_OK(candidate->Add(seq, kTypeRangeDeletion, "c", "w", nullptr,
                                false));
        Arena arena;
        auto ranges = candidate->NewRangeTombstoneIterator(
            ReadOptions(), kMaxSequenceNumber, false /* immutable_memtable */);
        ASSERT_NE(ranges, nullptr);
        ranges->SeekToFirst();
        ASSERT_TRUE(ranges->Valid());
        ASSERT_EQ(ranges->start_key(), Slice("c"));
        delete ranges;
      }
    }
  }
}

class MockMemTableRep : public MemTableRep {
 public:
  explicit MockMemTableRep(Allocator* allocator, MemTableRep* rep)
      : MemTableRep(allocator), rep_(rep), num_insert_with_hint_(0) {}

  KeyHandle Allocate(const size_t len, char** buf) override {
    return rep_->Allocate(len, buf);
  }

  void Insert(KeyHandle handle) override { rep_->Insert(handle); }

  void InsertWithHint(KeyHandle handle, void** hint) override {
    num_insert_with_hint_++;
    EXPECT_NE(nullptr, hint);
    last_hint_in_ = *hint;
    rep_->InsertWithHint(handle, hint);
    last_hint_out_ = *hint;
  }

  bool Contains(const char* key) const override { return rep_->Contains(key); }

  void Get(const LookupKey& k, void* callback_args,
           bool (*callback_func)(void* arg, const char* entry), Status* error) override {
    rep_->Get(k, callback_args, callback_func, error);
  }

  size_t ApproximateMemoryUsage() override {
    return rep_->ApproximateMemoryUsage();
  }

  Iterator* GetIterator(Arena* arena) override {
    return rep_->GetIterator(arena);
  }

  void* last_hint_in() { return last_hint_in_; }
  void* last_hint_out() { return last_hint_out_; }
  int num_insert_with_hint() { return num_insert_with_hint_; }

 private:
  std::unique_ptr<MemTableRep> rep_;
  void* last_hint_in_;
  void* last_hint_out_;
  int num_insert_with_hint_;
};

class MockMemTableRepFactory : public MemTableRepFactory {
 public:
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger) override {
    SkipListFactory factory;
    MemTableRep* skiplist_rep =
        factory.CreateMemTableRep(cmp, allocator, transform, logger);
    mock_rep_ = new MockMemTableRep(allocator, skiplist_rep);
    return mock_rep_;
  }

  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* allocator,
                                 const SliceTransform* transform,
                                 Logger* logger,
                                 uint32_t column_family_id) override {
    last_column_family_id_ = column_family_id;
    return CreateMemTableRep(cmp, allocator, transform, logger);
  }

  const char* Name() const override { return "MockMemTableRepFactory"; }

  MockMemTableRep* rep() { return mock_rep_; }

  bool IsInsertConcurrentlySupported() const override { return false; }

  uint32_t GetLastColumnFamilyId() { return last_column_family_id_; }

 private:
  MockMemTableRep* mock_rep_;
  // workaround since there's no std::numeric_limits<uint32_t>::max() yet.
  uint32_t last_column_family_id_ = static_cast<uint32_t>(-1);
};

class TestPrefixExtractor : public SliceTransform {
 public:
  const char* Name() const override { return "TestPrefixExtractor"; }

  Slice Transform(const Slice& key) const override {
    const char* p = separator(key);
    if (p == nullptr) {
      return Slice();
    }
    return Slice(key.data(), p - key.data() + 1);
  }

  bool InDomain(const Slice& key) const override {
    return separator(key) != nullptr;
  }

  bool InRange(const Slice& /*key*/) const override { return false; }

 private:
  const char* separator(const Slice& key) const {
    return reinterpret_cast<const char*>(memchr(key.data(), '_', key.size()));
  }
};

// Test that ::Add properly returns false when inserting duplicate keys
TEST_F(DBMemTableTest, DuplicateSeq) {
  SequenceNumber seq = 123;
  std::string value;
  MergeContext merge_context;
  Options options;
  InternalKeyComparator ikey_cmp(options.comparator);
  ReadRangeDelAggregator range_del_agg(&ikey_cmp,
                                       kMaxSequenceNumber /* upper_bound */);

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */);

  // Write some keys and make sure it returns false on duplicates
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the type should still cause the duplicatae key
  ASSERT_TRUE(
      mem->Add(seq, kTypeMerge, "key", "value2", nullptr /* kv_prot_info */)
          .IsTryAgain());
  // Changing the seq number will make the key fresh
  ASSERT_OK(mem->Add(seq + 1, kTypeMerge, "key", "value2",
                     nullptr /* kv_prot_info */));
  // Test with different types for duplicate keys
  ASSERT_TRUE(
      mem->Add(seq, kTypeDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());
  ASSERT_TRUE(
      mem->Add(seq, kTypeSingleDeletion, "key", "", nullptr /* kv_prot_info */)
          .IsTryAgain());

  // Test the duplicate keys under stress
  for (int i = 0; i < 10000; i++) {
    bool insert_dup = i % 10 == 1;
    if (!insert_dup) {
      seq++;
    }
    Status s = mem->Add(seq, kTypeValue, "foo", "value" + std::to_string(seq),
                        nullptr /* kv_prot_info */);
    if (insert_dup) {
      ASSERT_TRUE(s.IsTryAgain());
    } else {
      ASSERT_OK(s);
    }
  }
  delete mem;

  // Test with InsertWithHint
  options.memtable_insert_with_hint_prefix_extractor.reset(
      new TestPrefixExtractor());  // which uses _ to extract the prefix
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */);
  // Insert a duplicate key with _ in it
  ASSERT_OK(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */));
  ASSERT_TRUE(
      mem->Add(seq, kTypeValue, "key_1", "value", nullptr /* kv_prot_info */)
          .IsTryAgain());
  delete mem;

  // Test when InsertConcurrently will be invoked
  options.allow_concurrent_memtable_write = true;
  ioptions = ImmutableOptions(options);
  mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                     kMaxSequenceNumber, 0 /* column_family_id */);
  MemTablePostProcessInfo post_process_info;
  ASSERT_OK(mem->Add(seq, kTypeValue, "key", "value",
                     nullptr /* kv_prot_info */, true, &post_process_info));
  ASSERT_TRUE(mem->Add(seq, kTypeValue, "key", "value",
                       nullptr /* kv_prot_info */, true, &post_process_info)
                  .IsTryAgain());
  delete mem;
}

// A simple test to verify that the concurrent merge writes is functional
TEST_F(DBMemTableTest, ConcurrentMergeWrite) {
  int num_ops = 1000;
  std::string value;
  MergeContext merge_context;
  Options options;
  // A merge operator that is not sensitive to concurrent writes since in this
  // test we don't order the writes.
  options.merge_operator = MergeOperators::CreateUInt64AddOperator();

  // Create a MemTable
  InternalKeyComparator cmp(BytewiseComparator());
  auto factory = std::make_shared<SkipListFactory>();
  options.memtable_factory = factory;
  options.allow_concurrent_memtable_write = true;
  ImmutableOptions ioptions(options);
  WriteBufferManager wb(options.db_write_buffer_size);
  MemTable* mem = new MemTable(cmp, ioptions, MutableCFOptions(options), &wb,
                               kMaxSequenceNumber, 0 /* column_family_id */);

  // Put 0 as the base
  PutFixed64(&value, static_cast<uint64_t>(0));
  ASSERT_OK(mem->Add(0, kTypeValue, "key", value, nullptr /* kv_prot_info */));
  value.clear();

  // Write Merge concurrently
  ROCKSDB_NAMESPACE::port::Thread write_thread1([&]() {
    MemTablePostProcessInfo post_process_info1;
    std::string v1;
    for (int seq = 1; seq < num_ops / 2; seq++) {
      PutFixed64(&v1, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v1, nullptr /* kv_prot_info */,
                         true, &post_process_info1));
      v1.clear();
    }
  });
  ROCKSDB_NAMESPACE::port::Thread write_thread2([&]() {
    MemTablePostProcessInfo post_process_info2;
    std::string v2;
    for (int seq = num_ops / 2; seq < num_ops; seq++) {
      PutFixed64(&v2, seq);
      ASSERT_OK(mem->Add(seq, kTypeMerge, "key", v2, nullptr /* kv_prot_info */,
                         true, &post_process_info2));
      v2.clear();
    }
  });
  write_thread1.join();
  write_thread2.join();

  Status status;
  ReadOptions roptions;
  SequenceNumber max_covering_tombstone_seq = 0;
  LookupKey lkey("key", kMaxSequenceNumber);
  bool res = mem->Get(lkey, &value, /*columns=*/nullptr, /*timestamp=*/nullptr,
                      &status, &merge_context, &max_covering_tombstone_seq,
                      roptions, false /* immutable_memtable */);
  ASSERT_OK(status);
  ASSERT_TRUE(res);
  uint64_t ivalue = DecodeFixed64(Slice(value).data());
  uint64_t sum = 0;
  for (int seq = 0; seq < num_ops; seq++) {
    sum += seq;
  }
  ASSERT_EQ(ivalue, sum);

  delete mem;
}

TEST_F(DBMemTableTest, InsertHintPrefixSurvivesCallerBufferReuse) {
  Options options;
  auto factory = std::make_shared<MockMemTableRepFactory>();
  options.memtable_factory = factory;
  options.memtable_insert_with_hint_prefix_extractor.reset(
      new TestPrefixExtractor());
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions immutable(options);
  WriteBufferManager manager(0);
  std::unique_ptr<MemTable> mem(new MemTable(
      cmp, immutable, MutableCFOptions(options), &manager,
      kMaxSequenceNumber, 0));
  MockMemTableRep* rep = factory->rep();
  std::string key = "foo_k1";
  ASSERT_OK(mem->Add(1, kTypeValue, key, "v", nullptr));
  void* foo_hint = rep->last_hint_out();
  ASSERT_NE(foo_hint, nullptr);
  key.replace(0, key.size(), "bar_k2");
  ASSERT_OK(mem->Add(2, kTypeValue, key, "v", nullptr));
  ASSERT_EQ(rep->last_hint_in(), nullptr);
  ASSERT_NE(rep->last_hint_out(), foo_hint);
  key.replace(0, key.size(), "foo_k3");
  ASSERT_OK(mem->Add(3, kTypeValue, key, "v", nullptr));
  ASSERT_EQ(rep->last_hint_in(), foo_hint);
}

TEST_F(DBMemTableTest, InsertHintAcceptsEmptyPrefix) {
  Options options;
  auto factory = std::make_shared<MockMemTableRepFactory>();
  options.memtable_factory = factory;
  options.memtable_insert_with_hint_prefix_extractor.reset(
      NewFixedPrefixTransform(0));
  InternalKeyComparator cmp(BytewiseComparator());
  ImmutableOptions immutable(options);
  WriteBufferManager manager(0);
  std::unique_ptr<MemTable> mem(new MemTable(
      cmp, immutable, MutableCFOptions(options), &manager,
      kMaxSequenceNumber, 0));
  auto* rep = factory->rep();
  ASSERT_OK(mem->Add(1, kTypeValue, "first", "v1", nullptr));
  void* hint = rep->last_hint_out();
  ASSERT_NE(hint, nullptr);
  ASSERT_OK(mem->Add(2, kTypeValue, "second", "v2", nullptr));
  ASSERT_EQ(rep->last_hint_in(), hint);
  ASSERT_EQ(rep->last_hint_out(), hint);
  ASSERT_OK(mem->Add(3, kTypeValue, "", "v3", nullptr));
  ASSERT_EQ(rep->last_hint_in(), hint);
  ASSERT_EQ(rep->num_insert_with_hint(), 3);
}

TEST_F(DBMemTableTest, InsertWithHint) {
  Options options;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory.reset(new MockMemTableRepFactory());
  options.memtable_insert_with_hint_prefix_extractor.reset(
      new TestPrefixExtractor());
  options.env = env_;
  Reopen(options);
  MockMemTableRep* rep =
      reinterpret_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
          ->rep();
  ASSERT_OK(Put("foo_k1", "foo_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_foo = rep->last_hint_out();
  ASSERT_OK(Put("foo_k2", "foo_v2"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("foo_k3", "foo_v3"));
  ASSERT_EQ(hint_foo, rep->last_hint_in());
  ASSERT_EQ(hint_foo, rep->last_hint_out());
  ASSERT_OK(Put("bar_k1", "bar_v1"));
  ASSERT_EQ(nullptr, rep->last_hint_in());
  void* hint_bar = rep->last_hint_out();
  ASSERT_NE(hint_foo, hint_bar);
  ASSERT_OK(Put("bar_k2", "bar_v2"));
  ASSERT_EQ(hint_bar, rep->last_hint_in());
  ASSERT_EQ(hint_bar, rep->last_hint_out());
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_OK(Put("NotInPrefixDomain", "vvv"));
  ASSERT_EQ(5, rep->num_insert_with_hint());
  ASSERT_EQ("foo_v1", Get("foo_k1"));
  ASSERT_EQ("foo_v2", Get("foo_k2"));
  ASSERT_EQ("foo_v3", Get("foo_k3"));
  ASSERT_EQ("bar_v1", Get("bar_k1"));
  ASSERT_EQ("bar_v2", Get("bar_k2"));
  ASSERT_EQ("vvv", Get("NotInPrefixDomain"));
}

TEST_F(DBMemTableTest, ColumnFamilyId) {
  // Verifies MemTableRepFactory is told the right column family id.
  Options options;
  options.env = CurrentOptions().env;
  options.allow_concurrent_memtable_write = false;
  options.create_if_missing = true;
  options.memtable_factory.reset(new MockMemTableRepFactory());
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);

  for (uint32_t cf = 0; cf < 2; ++cf) {
    ASSERT_OK(Put(cf, "key", "val"));
    ASSERT_OK(Flush(cf));
    ASSERT_EQ(
        cf, static_cast<MockMemTableRepFactory*>(options.memtable_factory.get())
                ->GetLastColumnFamilyId());
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
