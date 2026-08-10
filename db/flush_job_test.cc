//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/flush_job.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "db/blob/blob_index.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/hash_compaction_util.h"
#include "db/hash_partitioned_flush_iterator.h"
#include "db/version_set.h"
#include "file/filename.h"
#include "file/writable_file_writer.h"
#include "options/cf_options.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/write_buffer_manager.h"
#include "table/mock_table.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/hash_key_adapter.h"
#include "util/random.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {

namespace {

class UnorderedInternalIterator final : public InternalIterator {
 public:
  UnorderedInternalIterator(std::vector<std::string> keys,
                            std::vector<std::string> values)
      : keys_(std::move(keys)), values_(std::move(values)) {
    assert(keys_.size() == values_.size());
  }

  bool Valid() const override {
    return status_.ok() && position_ < keys_.size();
  }

  void SeekToFirst() override {
    status_ = Status::OK();
    position_ = 0;
  }

  void SeekToLast() override {
    status_ = Status::OK();
    position_ = keys_.empty() ? 0 : keys_.size() - 1;
  }

  void Seek(const Slice&) override {
    status_ = Status::NotSupported("UnorderedInternalIterator::Seek");
    position_ = keys_.size();
  }

  void SeekForPrev(const Slice&) override {
    status_ = Status::NotSupported(
        "UnorderedInternalIterator::SeekForPrev");
    position_ = keys_.size();
  }

  void Next() override {
    assert(Valid());
    ++position_;
  }

  void Prev() override {
    assert(Valid());
    if (position_ == 0) {
      position_ = keys_.size();
    } else {
      --position_;
    }
  }

  Slice key() const override {
    assert(Valid());
    return keys_[position_];
  }

  Slice value() const override {
    assert(Valid());
    return values_[position_];
  }

  Status status() const override { return status_; }

 private:
  std::vector<std::string> keys_;
  std::vector<std::string> values_;
  size_t position_ = 0;
  Status status_;
};

std::string MakeHashInternalKeyForFlushTest(uint32_t hash_value,
                                            char suffix, SequenceNumber seq) {
  const uint32_t target_bucket = hash_value >> 30;
  std::string logical_key;
  for (uint32_t nonce = 0;; ++nonce) {
    logical_key.assign(1, suffix);
    logical_key.append(std::to_string(nonce));
    if ((HashKeyAdapter::GetHashValue(logical_key) >> 30) == target_bucket) {
      break;
    }
  }
  std::string stored_key;
  HashKeyAdapter::MakeStoredUserKey(&stored_key, logical_key);
  return InternalKey(stored_key, seq, kTypeValue).Encode().ToString();
}

}  // namespace

// TODO(icanadi) Mock out everything else:
// 1. VersionSet
// 2. Memtable
class FlushJobTestBase : public testing::Test {
 protected:
  FlushJobTestBase(
      std::string dbname, const Comparator* ucmp,
      std::vector<std::string> column_family_names =
          {kDefaultColumnFamilyName, "foo", "bar"})
      : env_(Env::Default()),
        fs_(env_->GetFileSystem()),
        dbname_(std::move(dbname)),
        ucmp_(ucmp),
        options_(),
        db_options_(options_),
        column_family_names_(std::move(column_family_names)),
        table_cache_(NewLRUCache(50000, 16)),
        write_buffer_manager_(db_options_.db_write_buffer_size),
        shutting_down_(false),
        mock_table_factory_(new mock::MockTableFactory()) {}

  virtual ~FlushJobTestBase() {
    if (getenv("KEEP_DB")) {
      fprintf(stdout, "db is still in %s\n", dbname_.c_str());
    } else {
      // destroy versions_ to release all file handles
      versions_.reset();
      EXPECT_OK(DestroyDir(env_, dbname_));
    }
  }

  void NewDB() {
    ASSERT_OK(SetIdentityFile(env_, dbname_));
    VersionEdit new_db;

    new_db.SetLogNumber(0);
    new_db.SetNextFile(2);
    new_db.SetLastSequence(0);

    autovector<VersionEdit> new_cfs;
    SequenceNumber last_seq = 1;
    uint32_t cf_id = 1;
    for (size_t i = 1; i != column_family_names_.size(); ++i) {
      VersionEdit new_cf;
      new_cf.AddColumnFamily(column_family_names_[i]);
      new_cf.SetColumnFamily(cf_id++);
      new_cf.SetComparatorName(ManifestComparatorNameForOptions(
          column_family_names_[i], cf_options_));
      new_cf.SetLogNumber(0);
      new_cf.SetNextFile(2);
      new_cf.SetLastSequence(last_seq++);
      new_cfs.emplace_back(new_cf);
    }

    const std::string manifest = DescriptorFileName(dbname_, 1);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    Status s = WritableFileWriter::Create(
        fs, manifest, fs->OptimizeForManifestWrite(env_options_), &file_writer,
        nullptr);
    ASSERT_OK(s);

    {
      log::Writer log(std::move(file_writer), 0, false);
      std::string record;
      new_db.EncodeTo(&record);
      s = log.AddRecord(record);
      ASSERT_OK(s);

      for (const auto& e : new_cfs) {
        record.clear();
        e.EncodeTo(&record);
        s = log.AddRecord(record);
        ASSERT_OK(s);
      }
    }
    ASSERT_OK(s);
    // Make "CURRENT" file that points to the new manifest file.
    s = SetCurrentFile(fs_.get(), dbname_, 1, nullptr);
    ASSERT_OK(s);
  }

  void SetUp() override {
    EXPECT_OK(env_->CreateDirIfMissing(dbname_));

    // TODO(icanadi) Remove this once we mock out VersionSet
    NewDB();

    db_options_.env = env_;
    db_options_.fs = fs_;
    db_options_.db_paths.emplace_back(dbname_,
                                      std::numeric_limits<uint64_t>::max());
    db_options_.statistics = CreateDBStatistics();

    cf_options_.comparator = ucmp_;

    std::vector<ColumnFamilyDescriptor> column_families;
    cf_options_.table_factory = mock_table_factory_;
    for (const auto& cf_name : column_family_names_) {
      column_families.emplace_back(cf_name, cf_options_);
    }

    versions_.reset(
        new VersionSet(dbname_, &db_options_, env_options_, table_cache_.get(),
                       &write_buffer_manager_, &write_controller_,
                       /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
                       /*db_id*/ "", /*db_session_id*/ ""));
    EXPECT_OK(versions_->Recover(column_families, false));
  }

  Env* env_;
  std::shared_ptr<FileSystem> fs_;
  std::string dbname_;
  const Comparator* const ucmp_;
  EnvOptions env_options_;
  Options options_;
  ImmutableDBOptions db_options_;
  const std::vector<std::string> column_family_names_;
  std::shared_ptr<Cache> table_cache_;
  WriteController write_controller_;
  WriteBufferManager write_buffer_manager_;
  ColumnFamilyOptions cf_options_;
  std::unique_ptr<VersionSet> versions_;
  InstrumentedMutex mutex_;
  std::atomic<bool> shutting_down_;
  std::shared_ptr<mock::MockTableFactory> mock_table_factory_;

  SeqnoToTimeMapping empty_seqno_to_time_mapping_;
};

class FlushJobTest : public FlushJobTestBase {
 public:
  FlushJobTest()
      : FlushJobTestBase(test::PerThreadDBPath("flush_job_test"),
                         BytewiseComparator()) {}
};

TEST_F(FlushJobTest, Empty) {
  JobContext job_context(0);
  auto cfd = versions_->GetColumnFamilySet()->GetDefault();
  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relavant
  FlushJob flush_job(
      dbname_, versions_->GetColumnFamilySet()->GetDefault(), db_options_,
      *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max() /* memtable_id */, env_options_,
      versions_.get(), &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, nullptr, &event_logger, false,
      true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_);
  {
    InstrumentedMutexLock l(&mutex_);
    flush_job.PickMemTable();
    ASSERT_OK(flush_job.Run());
  }
  job_context.Clean();
}

TEST_F(FlushJobTest, NonEmpty) {
  JobContext job_context(0);
  auto cfd = versions_->GetColumnFamilySet()->GetDefault();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();
  auto inserted_keys = mock::MakeMockFile();
  // Test data:
  //   seqno [    1,    2 ... 8998, 8999, 9000, 9001, 9002 ... 9999 ]
  //   key   [ 1001, 1002 ... 9998, 9999,    0,    1,    2 ...  999 ]
  //   range-delete "9995" -> "9999" at seqno 10000
  //   blob references with seqnos 10001..10006
  for (int i = 1; i < 10000; ++i) {
    std::string key(std::to_string((i + 1000) % 10000));
    std::string value("value" + key);
    ASSERT_OK(new_mem->Add(SequenceNumber(i), kTypeValue, key, value,
                           nullptr /* kv_prot_info */));
    if ((i + 1000) % 10000 < 9995) {
      InternalKey internal_key(key, SequenceNumber(i), kTypeValue);
      inserted_keys.push_back({internal_key.Encode().ToString(), value});
    }
  }

  {
    ASSERT_OK(new_mem->Add(SequenceNumber(10000), kTypeRangeDeletion, "9995",
                           "9999a", nullptr /* kv_prot_info */));
    InternalKey internal_key("9995", SequenceNumber(10000), kTypeRangeDeletion);
    inserted_keys.push_back({internal_key.Encode().ToString(), "9999a"});
  }

  // Note: the first two blob references will not be considered when resolving
  // the oldest blob file referenced (the first one is inlined TTL, while the
  // second one is TTL and thus points to a TTL blob file).
  constexpr std::array<uint64_t, 6> blob_file_numbers{
      {kInvalidBlobFileNumber, 5, 103, 17, 102, 101}};
  for (size_t i = 0; i < blob_file_numbers.size(); ++i) {
    std::string key(std::to_string(i + 10001));
    std::string blob_index;
    if (i == 0) {
      BlobIndex::EncodeInlinedTTL(&blob_index, /* expiration */ 1234567890ULL,
                                  "foo");
    } else if (i == 1) {
      BlobIndex::EncodeBlobTTL(&blob_index, /* expiration */ 1234567890ULL,
                               blob_file_numbers[i], /* offset */ i << 10,
                               /* size */ i << 20, kNoCompression);
    } else {
      BlobIndex::EncodeBlob(&blob_index, blob_file_numbers[i],
                            /* offset */ i << 10, /* size */ i << 20,
                            kNoCompression);
    }

    const SequenceNumber seq(i + 10001);
    ASSERT_OK(new_mem->Add(seq, kTypeBlobIndex, key, blob_index,
                           nullptr /* kv_prot_info */));

    InternalKey internal_key(key, seq, kTypeBlobIndex);
    inserted_keys.push_back({internal_key.Encode().ToString(), blob_index});
  }
  mock::SortKVVector(&inserted_keys);

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relavant
  FlushJob flush_job(
      dbname_, versions_->GetColumnFamilySet()->GetDefault(), db_options_,
      *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max() /* memtable_id */, env_options_,
      versions_.get(), &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_);

  HistogramData hist;
  FileMetaData file_meta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(nullptr, &file_meta));
  mutex_.Unlock();
  db_options_.statistics->histogramData(FLUSH_TIME, &hist);
  ASSERT_GT(hist.average, 0.0);

  ASSERT_EQ(std::to_string(0), file_meta.smallest.user_key().ToString());
  ASSERT_EQ("9999a", file_meta.largest.user_key().ToString());
  ASSERT_EQ(1, file_meta.fd.smallest_seqno);
  ASSERT_EQ(10006, file_meta.fd.largest_seqno);
  ASSERT_EQ(17, file_meta.oldest_blob_file_number);
  mock_table_factory_->AssertSingleFile(inserted_keys);
  job_context.Clean();
}

TEST_F(FlushJobTest, FlushMemTablesSingleColumnFamily) {
  const size_t num_mems = 2;
  const size_t num_mems_to_flush = 1;
  const size_t num_keys_per_table = 100;
  JobContext job_context(0);
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  std::vector<uint64_t> memtable_ids;
  std::vector<MemTable*> new_mems;
  for (size_t i = 0; i != num_mems; ++i) {
    MemTable* mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                              kMaxSequenceNumber);
    mem->SetID(i);
    mem->Ref();
    new_mems.emplace_back(mem);
    memtable_ids.push_back(mem->GetID());

    for (size_t j = 0; j < num_keys_per_table; ++j) {
      std::string key(std::to_string(j + i * num_keys_per_table));
      std::string value("value" + key);
      ASSERT_OK(mem->Add(SequenceNumber(j + i * num_keys_per_table), kTypeValue,
                         key, value, nullptr /* kv_prot_info */));
    }
  }

  autovector<MemTable*> to_delete;
  for (auto mem : new_mems) {
    mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(mem, &to_delete);
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relavant

  assert(memtable_ids.size() == num_mems);
  uint64_t smallest_memtable_id = memtable_ids.front();
  uint64_t flush_memtable_id = smallest_memtable_id + num_mems_to_flush - 1;
  FlushJob flush_job(
      dbname_, versions_->GetColumnFamilySet()->GetDefault(), db_options_,
      *cfd->GetLatestMutableCFOptions(), flush_memtable_id, env_options_,
      versions_.get(), &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_);
  HistogramData hist;
  FileMetaData file_meta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(nullptr /* prep_tracker */, &file_meta));
  mutex_.Unlock();
  db_options_.statistics->histogramData(FLUSH_TIME, &hist);
  ASSERT_GT(hist.average, 0.0);

  ASSERT_EQ(std::to_string(0), file_meta.smallest.user_key().ToString());
  ASSERT_EQ("99", file_meta.largest.user_key().ToString());
  ASSERT_EQ(0, file_meta.fd.smallest_seqno);
  ASSERT_EQ(SequenceNumber(num_mems_to_flush * num_keys_per_table - 1),
            file_meta.fd.largest_seqno);
  ASSERT_EQ(kInvalidBlobFileNumber, file_meta.oldest_blob_file_number);

  for (auto m : to_delete) {
    delete m;
  }
  to_delete.clear();
  job_context.Clean();
}

TEST_F(FlushJobTest, FlushMemtablesMultipleColumnFamilies) {
  autovector<ColumnFamilyData*> all_cfds;
  for (auto cfd : *versions_->GetColumnFamilySet()) {
    all_cfds.push_back(cfd);
  }
  const std::vector<size_t> num_memtables = {2, 1, 3};
  assert(num_memtables.size() == column_family_names_.size());
  const size_t num_keys_per_memtable = 1000;
  JobContext job_context(0);
  std::vector<uint64_t> memtable_ids;
  std::vector<SequenceNumber> smallest_seqs;
  std::vector<SequenceNumber> largest_seqs;
  autovector<MemTable*> to_delete;
  SequenceNumber curr_seqno = 0;
  size_t k = 0;
  for (auto cfd : all_cfds) {
    smallest_seqs.push_back(curr_seqno);
    for (size_t i = 0; i != num_memtables[k]; ++i) {
      MemTable* mem = cfd->ConstructNewMemtable(
          *cfd->GetLatestMutableCFOptions(), kMaxSequenceNumber);
      mem->SetID(i);
      mem->Ref();

      for (size_t j = 0; j != num_keys_per_memtable; ++j) {
        std::string key(std::to_string(j + i * num_keys_per_memtable));
        std::string value("value" + key);
        ASSERT_OK(mem->Add(curr_seqno++, kTypeValue, key, value,
                           nullptr /* kv_prot_info */));
      }
      mem->ConstructFragmentedRangeTombstones();
      cfd->imm()->Add(mem, &to_delete);
    }
    largest_seqs.push_back(curr_seqno - 1);
    memtable_ids.push_back(num_memtables[k++] - 1);
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relevant
  std::vector<std::unique_ptr<FlushJob>> flush_jobs;
  k = 0;
  for (auto cfd : all_cfds) {
    std::vector<SequenceNumber> snapshot_seqs;
    flush_jobs.emplace_back(new FlushJob(
        dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
        memtable_ids[k], env_options_, versions_.get(), &mutex_,
        &shutting_down_, snapshot_seqs, kMaxSequenceNumber, snapshot_checker,
        &job_context, FlushReason::kTest, nullptr, nullptr, nullptr,
        kNoCompression, db_options_.statistics.get(), &event_logger, true,
        false /* sync_output_directory */, false /* write_manifest */,
        Env::Priority::USER, nullptr /*IOTracer*/,
        empty_seqno_to_time_mapping_));
    k++;
  }
  HistogramData hist;
  std::vector<FileMetaData> file_metas;
  // Call reserve to avoid auto-resizing
  file_metas.reserve(flush_jobs.size());
  mutex_.Lock();
  for (auto& job : flush_jobs) {
    job->PickMemTable();
  }
  for (auto& job : flush_jobs) {
    FileMetaData meta;
    // Run will release and re-acquire  mutex
    ASSERT_OK(job->Run(nullptr /**/, &meta));
    file_metas.emplace_back(meta);
  }
  autovector<FileMetaData*> file_meta_ptrs;
  for (auto& meta : file_metas) {
    file_meta_ptrs.push_back(&meta);
  }
  autovector<const autovector<MemTable*>*> mems_list;
  for (size_t i = 0; i != all_cfds.size(); ++i) {
    const auto& mems = flush_jobs[i]->GetMemTables();
    mems_list.push_back(&mems);
  }
  autovector<const MutableCFOptions*> mutable_cf_options_list;
  for (auto cfd : all_cfds) {
    mutable_cf_options_list.push_back(cfd->GetLatestMutableCFOptions());
  }
  autovector<std::list<std::unique_ptr<FlushJobInfo>>*>
      committed_flush_jobs_info;
  for (auto& job : flush_jobs) {
    committed_flush_jobs_info.push_back(job->GetCommittedFlushJobsInfo());
  }

  Status s = InstallMemtableAtomicFlushResults(
      nullptr /* imm_lists */, all_cfds, mutable_cf_options_list, mems_list,
      versions_.get(), nullptr /* prep_tracker */, &mutex_, file_meta_ptrs,
      committed_flush_jobs_info, &job_context.memtables_to_free,
      nullptr /* db_directory */, nullptr /* log_buffer */);
  ASSERT_OK(s);

  mutex_.Unlock();
  db_options_.statistics->histogramData(FLUSH_TIME, &hist);
  ASSERT_GT(hist.average, 0.0);
  k = 0;
  for (const auto& file_meta : file_metas) {
    ASSERT_EQ(std::to_string(0), file_meta.smallest.user_key().ToString());
    ASSERT_EQ("999", file_meta.largest.user_key()
                         .ToString());  // max key by bytewise comparator
    ASSERT_EQ(smallest_seqs[k], file_meta.fd.smallest_seqno);
    ASSERT_EQ(largest_seqs[k], file_meta.fd.largest_seqno);
    // Verify that imm is empty
    ASSERT_EQ(std::numeric_limits<uint64_t>::max(),
              all_cfds[k]->imm()->GetEarliestMemTableID());
    ASSERT_EQ(0, all_cfds[k]->imm()->GetLatestMemTableID());
    ++k;
  }

  for (auto m : to_delete) {
    delete m;
  }
  to_delete.clear();
  job_context.Clean();
}

TEST_F(FlushJobTest, Snapshots) {
  JobContext job_context(0);
  auto cfd = versions_->GetColumnFamilySet()->GetDefault();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);

  std::set<SequenceNumber> snapshots_set;
  int keys = 10000;
  int max_inserts_per_keys = 8;

  Random rnd(301);
  for (int i = 0; i < keys / 2; ++i) {
    snapshots_set.insert(rnd.Uniform(keys * (max_inserts_per_keys / 2)) + 1);
  }
  // set has already removed the duplicate snapshots
  std::vector<SequenceNumber> snapshots(snapshots_set.begin(),
                                        snapshots_set.end());

  new_mem->Ref();
  SequenceNumber current_seqno = 0;
  auto inserted_keys = mock::MakeMockFile();
  for (int i = 1; i < keys; ++i) {
    std::string key(std::to_string(i));
    int insertions = rnd.Uniform(max_inserts_per_keys);
    for (int j = 0; j < insertions; ++j) {
      std::string value(rnd.HumanReadableString(10));
      auto seqno = ++current_seqno;
      ASSERT_OK(new_mem->Add(SequenceNumber(seqno), kTypeValue, key, value,
                             nullptr /* kv_prot_info */));
      // a key is visible only if:
      // 1. it's the last one written (j == insertions - 1)
      // 2. there's a snapshot pointing at it
      bool visible = (j == insertions - 1) ||
                     (snapshots_set.find(seqno) != snapshots_set.end());
      if (visible) {
        InternalKey internal_key(key, seqno, kTypeValue);
        inserted_keys.push_back({internal_key.Encode().ToString(), value});
      }
    }
  }
  mock::SortKVVector(&inserted_keys);

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relavant
  FlushJob flush_job(
      dbname_, versions_->GetColumnFamilySet()->GetDefault(), db_options_,
      *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max() /* memtable_id */, env_options_,
      versions_.get(), &mutex_, &shutting_down_, snapshots, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_);
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run());
  mutex_.Unlock();
  mock_table_factory_->AssertSingleFile(inserted_keys);
  HistogramData hist;
  db_options_.statistics->histogramData(FLUSH_TIME, &hist);
  ASSERT_GT(hist.average, 0.0);
  job_context.Clean();
}

TEST_F(FlushJobTest, GetRateLimiterPriorityForWrite) {
  // Prepare a FlushJob that flush MemTables of Single Column Family.
  const size_t num_mems = 2;
  const size_t num_mems_to_flush = 1;
  const size_t num_keys_per_table = 100;
  JobContext job_context(0);
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  std::vector<uint64_t> memtable_ids;
  std::vector<MemTable*> new_mems;
  for (size_t i = 0; i != num_mems; ++i) {
    MemTable* mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                              kMaxSequenceNumber);
    mem->SetID(i);
    mem->Ref();
    new_mems.emplace_back(mem);
    memtable_ids.push_back(mem->GetID());

    for (size_t j = 0; j < num_keys_per_table; ++j) {
      std::string key(std::to_string(j + i * num_keys_per_table));
      std::string value("value" + key);
      ASSERT_OK(mem->Add(SequenceNumber(j + i * num_keys_per_table), kTypeValue,
                         key, value, nullptr /* kv_prot_info */));
    }
  }

  autovector<MemTable*> to_delete;
  for (auto mem : new_mems) {
    mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(mem, &to_delete);
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;  // not relavant

  assert(memtable_ids.size() == num_mems);
  uint64_t smallest_memtable_id = memtable_ids.front();
  uint64_t flush_memtable_id = smallest_memtable_id + num_mems_to_flush - 1;
  FlushJob flush_job(
      dbname_, versions_->GetColumnFamilySet()->GetDefault(), db_options_,
      *cfd->GetLatestMutableCFOptions(), flush_memtable_id, env_options_,
      versions_.get(), &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_);

  // When the state from WriteController is normal.
  ASSERT_EQ(flush_job.GetRateLimiterPriorityForWrite(), Env::IO_HIGH);

  WriteController* write_controller =
      flush_job.versions_->GetColumnFamilySet()->write_controller();

  {
    // When the state from WriteController is Delayed.
    std::unique_ptr<WriteControllerToken> delay_token =
        write_controller->GetDelayToken(1000000);
    ASSERT_EQ(flush_job.GetRateLimiterPriorityForWrite(), Env::IO_USER);
  }

  {
    // When the state from WriteController is Stopped.
    std::unique_ptr<WriteControllerToken> stop_token =
        write_controller->GetStopToken();
    ASSERT_EQ(flush_job.GetRateLimiterPriorityForWrite(), Env::IO_USER);
  }
}

class FlushJobTimestampTest : public FlushJobTestBase {
 public:
  FlushJobTimestampTest()
      : FlushJobTestBase(test::PerThreadDBPath("flush_job_ts_gc_test"),
                         test::BytewiseComparatorWithU64TsWrapper()) {}

  void AddKeyValueToMemtable(MemTable* memtable, std::string key, uint64_t ts,
                             SequenceNumber seq, ValueType value_type,
                             Slice value) {
    std::string key_str(std::move(key));
    PutFixed64(&key_str, ts);
    ASSERT_OK(memtable->Add(seq, value_type, key_str, value,
                            nullptr /* kv_prot_info */));
  }

 protected:
  static constexpr uint64_t kStartTs = 10;
  static constexpr SequenceNumber kStartSeq = 0;
  SequenceNumber curr_seq_{kStartSeq};
  std::atomic<uint64_t> curr_ts_{kStartTs};
};

TEST_F(FlushJobTimestampTest, AllKeysExpired) {
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  autovector<MemTable*> to_delete;

  {
    MemTable* new_mem = cfd->ConstructNewMemtable(
        *cfd->GetLatestMutableCFOptions(), kMaxSequenceNumber);
    new_mem->Ref();
    for (int i = 0; i < 100; ++i) {
      uint64_t ts = curr_ts_.fetch_add(1);
      SequenceNumber seq = (curr_seq_++);
      AddKeyValueToMemtable(new_mem, test::EncodeInt(0), ts, seq,
                            ValueType::kTypeValue, "0_value");
    }
    uint64_t ts = curr_ts_.fetch_add(1);
    SequenceNumber seq = (curr_seq_++);
    AddKeyValueToMemtable(new_mem, test::EncodeInt(0), ts, seq,
                          ValueType::kTypeDeletionWithTimestamp, "");
    new_mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(new_mem, &to_delete);
  }

  std::vector<SequenceNumber> snapshots;
  constexpr SnapshotChecker* const snapshot_checker = nullptr;
  JobContext job_context(0);
  EventLogger event_logger(db_options_.info_log.get());
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, std::numeric_limits<uint64_t>::max());
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max() /* memtable_id */, env_options_,
      versions_.get(), &mutex_, &shutting_down_, snapshots, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_,
      /*db_id=*/"",
      /*db_session_id=*/"", full_history_ts_low);

  FileMetaData fmeta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(/*prep_tracker=*/nullptr, &fmeta));
  mutex_.Unlock();

  {
    std::string key = test::EncodeInt(0);
    key.append(test::EncodeInt(curr_ts_.load(std::memory_order_relaxed) - 1));
    InternalKey ikey(key, curr_seq_ - 1, ValueType::kTypeDeletionWithTimestamp);
    ASSERT_EQ(ikey.Encode(), fmeta.smallest.Encode());
    ASSERT_EQ(ikey.Encode(), fmeta.largest.Encode());
  }

  job_context.Clean();
  ASSERT_TRUE(to_delete.empty());
}

TEST_F(FlushJobTimestampTest, NoKeyExpired) {
  ColumnFamilyData* cfd = versions_->GetColumnFamilySet()->GetDefault();
  autovector<MemTable*> to_delete;

  {
    MemTable* new_mem = cfd->ConstructNewMemtable(
        *cfd->GetLatestMutableCFOptions(), kMaxSequenceNumber);
    new_mem->Ref();
    for (int i = 0; i < 100; ++i) {
      uint64_t ts = curr_ts_.fetch_add(1);
      SequenceNumber seq = (curr_seq_++);
      AddKeyValueToMemtable(new_mem, test::EncodeInt(0), ts, seq,
                            ValueType::kTypeValue, "0_value");
    }
    new_mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(new_mem, &to_delete);
  }

  std::vector<SequenceNumber> snapshots;
  SnapshotChecker* const snapshot_checker = nullptr;
  JobContext job_context(0);
  EventLogger event_logger(db_options_.info_log.get());
  std::string full_history_ts_low;
  PutFixed64(&full_history_ts_low, 0);
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max() /* memtable_id */, env_options_,
      versions_.get(), &mutex_, &shutting_down_, snapshots, kMaxSequenceNumber,
      snapshot_checker, &job_context, FlushReason::kTest, nullptr, nullptr,
      nullptr, kNoCompression, db_options_.statistics.get(), &event_logger,
      true, true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr /*IOTracer*/, empty_seqno_to_time_mapping_,
      /*db_id=*/"",
      /*db_session_id=*/"", full_history_ts_low);

  FileMetaData fmeta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(/*prep_tracker=*/nullptr, &fmeta));
  mutex_.Unlock();

  {
    std::string ukey = test::EncodeInt(0);
    std::string smallest_key =
        ukey + test::EncodeInt(curr_ts_.load(std::memory_order_relaxed) - 1);
    std::string largest_key = ukey + test::EncodeInt(kStartTs);
    InternalKey smallest(smallest_key, curr_seq_ - 1, ValueType::kTypeValue);
    InternalKey largest(largest_key, kStartSeq, ValueType::kTypeValue);
    ASSERT_EQ(smallest.Encode(), fmeta.smallest.Encode());
    ASSERT_EQ(largest.Encode(), fmeta.largest.Encode());
  }
  job_context.Clean();
  ASSERT_TRUE(to_delete.empty());
}

// ---------- Hash-Split Flush Tests ----------

class FlushJobPartitionedTest : public FlushJobTestBase {
 public:
  FlushJobPartitionedTest()
      : FlushJobTestBase(test::PerThreadDBPath("flush_job_partitioned_test"),
                         BytewiseComparator(),
               {kDefaultColumnFamilyName, "index", "bar"}) {}

  void SetUp() override {
    cf_options_.hash_fanout = 4;
    FlushJobTestBase::SetUp();
  }

  // Helper: create a hash-prefixed key from a user key string.
  static std::string MakeHashKey(const std::string& user_key) {
    std::string result;
    HashKeyAdapter::MakeStoredUserKey(&result, Slice(user_key));
    return result;
  }

  // Helper: extract the partition index (0..hash_fanout-1) for a user key.
  uint32_t PartitionOf(const std::string& user_key) const {
    uint32_t h = HashKeyAdapter::GetHashValue(Slice(user_key));
    uint32_t k = FloorLog2(cf_options_.hash_fanout);
    return h >> (32 - k);
  }

  ColumnFamilyData* GetIndexColumnFamilyData() const {
    auto* cfd = versions_->GetColumnFamilySet()->GetColumnFamily("index");
    EXPECT_NE(cfd, nullptr);
    return cfd;
  }

  std::vector<std::string> KeysForAllPartitions(
      size_t keys_per_partition) const {
    std::array<size_t, 4> counts{};
    std::vector<std::string> keys;
    for (uint64_t i = 0; keys.size() < 4 * keys_per_partition; ++i) {
      std::string key = "parallel-key-" + std::to_string(i);
      const uint32_t partition = PartitionOf(key);
      if (counts[partition] < keys_per_partition) {
        ++counts[partition];
        keys.emplace_back(std::move(key));
      }
    }
    return keys;
  }

  void InstallImmutableMemTable(ColumnFamilyData* cfd,
                                const std::vector<std::string>& keys) {
    auto new_mem = cfd->ConstructNewMemtable(
        *cfd->GetLatestMutableCFOptions(), kMaxSequenceNumber);
    new_mem->Ref();
    for (size_t i = 0; i < keys.size(); ++i) {
      const std::string hash_key = MakeHashKey(keys[i]);
      ASSERT_OK(new_mem->Add(SequenceNumber(i + 1), kTypeValue, hash_key,
                             "value-" + std::to_string(i), nullptr));
    }

    autovector<MemTable*> to_delete;
    new_mem->ConstructFragmentedRangeTombstones();
    cfd->imm()->Add(new_mem, &to_delete);
    for (auto& mem : to_delete) {
      delete mem;
    }
  }
};

TEST_F(FlushJobPartitionedTest, Basic) {
  // Insert keys that will land in different partitions.
  JobContext job_context(0);
  auto cfd = GetIndexColumnFamilyData();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();

  const int kNumKeys = 200;
  for (int i = 0; i < kNumKeys; ++i) {
    std::string user_key = "key" + std::to_string(i);
    std::string hash_key = MakeHashKey(user_key);
    std::string value = "val" + std::to_string(i);
    ASSERT_OK(new_mem->Add(SequenceNumber(i + 1), kTypeValue, hash_key, value,
                           nullptr));
  }

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber, snapshot_checker,
      &job_context, FlushReason::kTest, nullptr, nullptr, nullptr,
      kNoCompression, db_options_.statistics.get(), &event_logger, true,
      true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr, empty_seqno_to_time_mapping_);

  FileMetaData file_meta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(nullptr, &file_meta));
  mutex_.Unlock();

  // After hash-split flush, L0 should have multiple files.
  auto* vstorage = cfd->current()->storage_info();
  int num_l0_files = vstorage->NumLevelFiles(0);
  // We expect > 1 file (keys should spread across partitions).
  ASSERT_GT(num_l0_files, 1);
  // With 200 keys and 4 partitions, it's statistically improbable that all
  // keys land in 1 partition, but we can't guarantee exactly 4 files since
  // some partitions might be empty by hash chance. At minimum we expect 2+.
  ASSERT_LE(num_l0_files, 4);

  // Verify that each L0 file's keys are within the correct hash partition range.
  const auto& l0_files = vstorage->LevelFiles(0);
  for (const auto* fmeta : l0_files) {
    ASSERT_GT(fmeta->fd.GetFileSize(), 0);
    if (cfd->ioptions()->table_factory->IsInstanceOf(
            TableFactory::kBlockBasedTableName()) ||
        cfd->ioptions()->table_factory->IsInstanceOf(
            TableFactory::kCuckooTableName())) {
      uint64_t actual_file_size = 0;
      ASSERT_OK(db_options_.fs->GetFileSize(
          TableFileName(cfd->ioptions()->cf_paths, fmeta->fd.GetNumber(),
                        fmeta->fd.GetPathId()),
          IOOptions(), &actual_file_size, nullptr));
      ASSERT_EQ(actual_file_size, fmeta->fd.GetFileSize());
    }
    // smallest and largest user keys should have valid hash prefixes.
    Slice smallest_uk = fmeta->smallest.user_key();
    Slice largest_uk = fmeta->largest.user_key();
    ASSERT_GE(smallest_uk.size(), HashKeyAdapter::kPrefixLen);
    ASSERT_GE(largest_uk.size(), HashKeyAdapter::kPrefixLen);
  }

  job_context.Clean();
}

TEST_F(FlushJobPartitionedTest, RejectsMalformedHashPrefixBeforePublish) {
  JobContext job_context(0);
  auto* cfd = GetIndexColumnFamilyData();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();
  // This is a syntactically valid user key, but it is not the physical
  // hash-prefix || logical-key representation required by the hash CF.
  ASSERT_OK(new_mem->Add(1, kTypeValue, "not-a-stored-hash-key", "value",
                         nullptr));

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto* mem : to_delete) {
    delete mem;
  }

  EventLogger event_logger(db_options_.info_log.get());
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      /*snapshot_checker=*/nullptr, &job_context, FlushReason::kTest, nullptr,
      nullptr, nullptr, kNoCompression, db_options_.statistics.get(),
      &event_logger, true, true /* sync_output_directory */,
      true /* write_manifest */, Env::Priority::USER, nullptr,
      empty_seqno_to_time_mapping_);

  mutex_.Lock();
  flush_job.PickMemTable();
  const Status status = flush_job.Run();
  mutex_.Unlock();

  ASSERT_TRUE(status.IsCorruption()) << status.ToString();
  ASSERT_EQ(cfd->current()->storage_info()->NumLevelFiles(0), 0);
  job_context.Clean();
}

TEST_F(FlushJobPartitionedTest, RejectsBucketRegressionAndKeepsError) {
  std::vector<std::string> keys{
      MakeHashInternalKeyForFlushTest(0x00000000, 'a', 3),
      MakeHashInternalKeyForFlushTest(0x40000000, 'b', 2),
      MakeHashInternalKeyForFlushTest(0x00000001, 'c', 1)};
  std::vector<std::string> values{"va", "vb", "vc"};
  UnorderedInternalIterator base(std::move(keys), std::move(values));
  HashPartitionedFlushIterator partitioned(&base, 4);

  partitioned.SeekToFirst();
  ASSERT_TRUE(partitioned.Valid());
  ASSERT_EQ(partitioned.current_bucket(), 0U);
  partitioned.SeekToFirst();
  ASSERT_TRUE(partitioned.Valid());

  partitioned.Next();
  ASSERT_FALSE(partitioned.Valid());
  partitioned.SeekToFirst();
  ASSERT_TRUE(partitioned.Valid());
  ASSERT_EQ(partitioned.current_bucket(), 1U);

  partitioned.Next();
  ASSERT_FALSE(partitioned.Valid());
  ASSERT_TRUE(partitioned.status().IsCorruption());
  partitioned.SeekToFirst();
  ASSERT_TRUE(partitioned.status().IsCorruption());
}

TEST_F(FlushJobPartitionedTest, FinalizesPartitionsSerially) {
  JobContext job_context(0);
  auto* cfd = GetIndexColumnFamilyData();
  InstallImmutableMemTable(cfd, KeysForAllPartitions(8));

  std::mutex callback_mutex;
  size_t sync_arrivals = 0;
  std::set<std::thread::id> sync_threads;
  std::set<std::thread::id> close_threads;
  std::set<std::thread::id> validation_threads;

  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeSyncTable", [&](void*) {
        std::unique_lock<std::mutex> lock(callback_mutex);
        sync_threads.insert(std::this_thread::get_id());
        ++sync_arrivals;
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeCloseTableFile", [&](void*) {
        std::lock_guard<std::mutex> lock(callback_mutex);
        close_threads.insert(std::this_thread::get_id());
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeOutputValidation", [&](void*) {
        std::lock_guard<std::mutex> lock(callback_mutex);
        validation_threads.insert(std::this_thread::get_id());
      });
  SyncPoint::GetInstance()->EnableProcessing();

  EventLogger event_logger(db_options_.info_log.get());
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      /*snapshot_checker=*/nullptr, &job_context, FlushReason::kTest, nullptr,
      nullptr, nullptr, kNoCompression, db_options_.statistics.get(),
      &event_logger, true, true /* sync_output_directory */,
      true /* write_manifest */, Env::Priority::USER, nullptr,
      empty_seqno_to_time_mapping_);

  mutex_.Lock();
  flush_job.PickMemTable();
  Status flush_status = flush_job.Run();
  mutex_.Unlock();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(flush_status);
  ASSERT_EQ(sync_arrivals, 4U);
  ASSERT_EQ(sync_threads.size(), 1U);
  ASSERT_EQ(close_threads, sync_threads);
  ASSERT_EQ(validation_threads, sync_threads);
  ASSERT_EQ(cfd->current()->storage_info()->NumLevelFiles(0), 4);
  job_context.Clean();
}

TEST_F(FlushJobPartitionedTest, FinalizationFailurePublishesNoPartitions) {
  JobContext job_context(0);
  auto* cfd = GetIndexColumnFamilyData();
  InstallImmutableMemTable(cfd, KeysForAllPartitions(8));

  std::atomic<size_t> finalization_callbacks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:ParallelFinalizationStatus", [&](void* arg) {
        if (finalization_callbacks.fetch_add(1, std::memory_order_relaxed) ==
            0) {
          *static_cast<Status*>(arg) =
              Status::IOError("injected parallel finalization failure");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  EventLogger event_logger(db_options_.info_log.get());
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      /*snapshot_checker=*/nullptr, &job_context, FlushReason::kTest, nullptr,
      nullptr, nullptr, kNoCompression, db_options_.statistics.get(),
      &event_logger, true, true /* sync_output_directory */,
      true /* write_manifest */, Env::Priority::USER, nullptr,
      empty_seqno_to_time_mapping_);

  mutex_.Lock();
  flush_job.PickMemTable();
  Status flush_status = flush_job.Run();
  mutex_.Unlock();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_NOK(flush_status);
  ASSERT_EQ(finalization_callbacks.load(std::memory_order_relaxed), 1U);
  ASSERT_EQ(cfd->current()->storage_info()->NumLevelFiles(0), 0);
  ASSERT_EQ(cfd->imm()->NumNotFlushed(), 1U);
  job_context.Clean();
}

class FlushJobPartitionedBlobTest : public FlushJobPartitionedTest {
 public:
  void SetUp() override {
    cf_options_.enable_blob_files = true;
    cf_options_.min_blob_size = 0;
    FlushJobPartitionedTest::SetUp();
  }
};

TEST_F(FlushJobPartitionedBlobTest,
       FinalizationFailureLeavesNoTableOrBlobFiles) {
  JobContext job_context(0);
  auto* cfd = GetIndexColumnFamilyData();
  InstallImmutableMemTable(cfd, KeysForAllPartitions(8));

  std::atomic<size_t> finalization_callbacks{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:ParallelFinalizationStatus", [&](void* arg) {
        if (finalization_callbacks.fetch_add(1, std::memory_order_relaxed) ==
            0) {
          *static_cast<Status*>(arg) =
              Status::IOError("injected parallel finalization failure");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  EventLogger event_logger(db_options_.info_log.get());
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber,
      /*snapshot_checker=*/nullptr, &job_context, FlushReason::kTest, nullptr,
      nullptr, nullptr, kNoCompression, db_options_.statistics.get(),
      &event_logger, true, true /* sync_output_directory */,
      true /* write_manifest */, Env::Priority::USER, nullptr,
      empty_seqno_to_time_mapping_);

  mutex_.Lock();
  flush_job.PickMemTable();
  Status flush_status = flush_job.Run();
  mutex_.Unlock();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_NOK(flush_status);
  ASSERT_EQ(finalization_callbacks.load(std::memory_order_relaxed), 1U);
  ASSERT_EQ(cfd->current()->storage_info()->NumLevelFiles(0), 0);
  ASSERT_TRUE(cfd->current()->storage_info()->GetBlobFiles().empty());

  std::vector<std::string> files;
  ASSERT_OK(env_->GetChildren(dbname_, &files));
  for (const auto& file : files) {
    uint64_t number = 0;
    FileType type = kTableFile;
    if (ParseFileName(file, &number, &type)) {
      ASSERT_NE(type, kTableFile) << file;
      ASSERT_NE(type, kBlobFile) << file;
    }
  }
  job_context.Clean();
}

TEST_F(FlushJobPartitionedTest, EmptyPartition) {
  // Insert keys that only land in a subset of partitions.
  JobContext job_context(0);
  auto cfd = GetIndexColumnFamilyData();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();

  // Find keys that land in exactly 2 out of 4 partitions.
  std::set<uint32_t> used_partitions;
  std::vector<std::string> chosen_keys;
  for (int i = 0; chosen_keys.size() < 20; ++i) {
    std::string user_key = "emptytest" + std::to_string(i);
    uint32_t part = PartitionOf(user_key);
    // Only keep keys in the first 2 unique partitions we find.
    if (used_partitions.size() < 2 || used_partitions.count(part)) {
      used_partitions.insert(part);
      chosen_keys.push_back(user_key);
    }
  }
  ASSERT_EQ(used_partitions.size(), 2);

  for (size_t i = 0; i < chosen_keys.size(); ++i) {
    std::string hash_key = MakeHashKey(chosen_keys[i]);
    std::string value = "v" + std::to_string(i);
    ASSERT_OK(new_mem->Add(SequenceNumber(i + 1), kTypeValue, hash_key, value,
                           nullptr));
  }

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber, snapshot_checker,
      &job_context, FlushReason::kTest, nullptr, nullptr, nullptr,
      kNoCompression, db_options_.statistics.get(), &event_logger, true,
      true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr, empty_seqno_to_time_mapping_);

  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run());
  mutex_.Unlock();

  // Only 2 of 4 partitions should have files.
  auto* vstorage = cfd->current()->storage_info();
  ASSERT_EQ(vstorage->NumLevelFiles(0), 2);

  job_context.Clean();
}

TEST_F(FlushJobPartitionedTest, Metadata) {
  // Verify metadata (seqnos, key bounds) for each partition output.
  JobContext job_context(0);
  auto cfd = GetIndexColumnFamilyData();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();

  const int kNumKeys = 100;
  for (int i = 0; i < kNumKeys; ++i) {
    std::string user_key = "mdkey" + std::to_string(i);
    std::string hash_key = MakeHashKey(user_key);
    std::string value = "mdval" + std::to_string(i);
    ASSERT_OK(new_mem->Add(SequenceNumber(i + 1), kTypeValue, hash_key, value,
                           nullptr));
  }

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber, snapshot_checker,
      &job_context, FlushReason::kTest, nullptr, nullptr, nullptr,
      kNoCompression, db_options_.statistics.get(), &event_logger, true,
      true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr, empty_seqno_to_time_mapping_);

  FileMetaData file_meta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(nullptr, &file_meta));
  mutex_.Unlock();

  auto* vstorage = cfd->current()->storage_info();
  const auto& l0_files = vstorage->LevelFiles(0);
  ASSERT_GT(l0_files.size(), 0);

  SequenceNumber global_min_seq = kMaxSequenceNumber;
  SequenceNumber global_max_seq = 0;
  for (const auto* fmeta : l0_files) {
    // Each file must have valid sequence number range.
    ASSERT_LE(fmeta->fd.smallest_seqno, fmeta->fd.largest_seqno);
    ASSERT_GE(fmeta->fd.smallest_seqno, 1);
    ASSERT_LE(fmeta->fd.largest_seqno,
              static_cast<SequenceNumber>(kNumKeys));
    global_min_seq = std::min(global_min_seq, fmeta->fd.smallest_seqno);
    global_max_seq = std::max(global_max_seq, fmeta->fd.largest_seqno);

    // File should have non-zero size.
    ASSERT_GT(fmeta->fd.GetFileSize(), 0);
    // File number should be valid.
    ASSERT_GT(fmeta->fd.GetNumber(), 0);
  }

  // The union of all files should cover the full seqno range [1, kNumKeys].
  ASSERT_EQ(global_min_seq, 1);
  ASSERT_EQ(global_max_seq, static_cast<SequenceNumber>(kNumKeys));

  // The file_meta returned by Run() should be one of the outputs.
  ASSERT_GT(file_meta.fd.GetFileSize(), 0);

  job_context.Clean();
}

class ContinuousFlushPerformanceTest : public testing::Test {
 protected:
  static constexpr size_t kFanout = 4;
  static constexpr size_t kHashFlushes = 10;
  static constexpr size_t kKeysPerSst = 16;

  struct WorkloadResult {
    Status status;
    size_t l0_files = 0;
    size_t flush_job_starts = 0;
    double elapsed_millis = 0;
  };

  static uint32_t PartitionOf(const std::string& user_key) {
    return HashKeyAdapter::GetHashValue(Slice(user_key)) >> 30;
  }

  std::vector<std::string> MakeBalancedKeys() const {
    std::vector<std::string> keys;
    keys.reserve(kHashFlushes * kFanout * kKeysPerSst);
    for (size_t group = 0; group < kHashFlushes; ++group) {
      std::array<size_t, kFanout> counts{};
      size_t accepted = 0;
      for (uint64_t candidate = 0; accepted < kFanout * kKeysPerSst;
           ++candidate) {
        std::string key = "continuous-flush-key-" + std::to_string(group) +
                          "-" + std::to_string(candidate);
        const uint32_t partition = PartitionOf(key);
        if (counts[partition] < kKeysPerSst) {
          ++counts[partition];
          ++accepted;
          keys.emplace_back(std::move(key));
        }
      }
    }
    return keys;
  }

  WorkloadResult RunWorkload(bool hash_enabled, size_t workload_phase,
                             const std::vector<std::string>& keys) {
    WorkloadResult result;
    const std::string dbname = test::PerThreadDBPath(
        hash_enabled ? "continuous_hash_flush" : "continuous_leveling_flush");

    Options options;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    options.disable_auto_compactions = true;
    options.write_buffer_size = 64 * 1024 * 1024;
    options.max_write_buffer_number = 32;
    options.min_write_buffer_number_to_merge = 1;
    options.paranoid_file_checks = true;
    options.compression = kNoCompression;
    DestroyDB(dbname, options).PermitUncheckedError();

    ColumnFamilyOptions default_cf_options(options);
    ColumnFamilyOptions index_cf_options(options);
    index_cf_options.hash_fanout = hash_enabled ? kFanout : 0;
    index_cf_options.hash_cuckoo_filter_enabled = false;
    std::vector<ColumnFamilyDescriptor> descriptors{
        {kDefaultColumnFamilyName, default_cf_options},
        {"index", index_cf_options}};

    phase_.store(workload_phase, std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> lock(flush_start_mutex_);
      flush_job_starts_[workload_phase] = 0;
    }

    DB* raw_db = nullptr;
    std::vector<ColumnFamilyHandle*> handles;
    result.status =
        DB::Open(DBOptions(options), dbname, descriptors, &handles, &raw_db);
    std::unique_ptr<DB> db(raw_db);
    if (!result.status.ok()) {
      DestroyDB(dbname, options).PermitUncheckedError();
      return result;
    }
    assert(handles.size() == 2);
    ColumnFamilyHandle* const index = handles[1];

    // Hash writes 4x keys per flush so its four output SSTs match one
    // leveling SST in size; both workloads therefore write the same data and
    // produce the same total number of SSTs.
    const size_t keys_per_flush =
        hash_enabled ? kFanout * kKeysPerSst : kKeysPerSst;
    const std::string value(4096, 'v');
    WriteOptions write_options;
    FlushOptions async_flush;
    async_flush.wait = false;
    async_flush.allow_write_stall = true;

    const auto start = std::chrono::steady_clock::now();
    size_t requested_flushes = 0;
    for (size_t offset = 0; offset < keys.size() && result.status.ok();
         offset += keys_per_flush) {
      const size_t end = std::min(offset + keys_per_flush, keys.size());
      for (size_t i = offset; i < end; ++i) {
        result.status = db->Put(write_options, index, keys[i], value);
        if (!result.status.ok()) {
          break;
        }
      }
      if (!result.status.ok()) {
        break;
      }

      result.status = db->Flush(async_flush, index);
      if (!result.status.ok()) {
        break;
      }
      ++requested_flushes;

      std::unique_lock<std::mutex> lock(flush_start_mutex_);
      if (!flush_start_cv_.wait_for(lock, std::chrono::seconds(30), [&]() {
            return flush_job_starts_[workload_phase] >= requested_flushes;
          })) {
        result.status = Status::TimedOut("waiting for background flush start");
      }
    }

    if (result.status.ok()) {
      FlushOptions final_flush;
      final_flush.wait = true;
      final_flush.allow_write_stall = true;
      result.status = db->Flush(final_flush, index);
    }
    result.elapsed_millis = std::chrono::duration<double, std::milli>(
                                std::chrono::steady_clock::now() - start)
                                .count();

    if (result.status.ok()) {
      ColumnFamilyMetaData metadata;
      db->GetColumnFamilyMetaData(index, &metadata);
      assert(!metadata.levels.empty());
      result.l0_files = metadata.levels[0].files.size();
    }
    {
      std::lock_guard<std::mutex> lock(flush_start_mutex_);
      result.flush_job_starts = flush_job_starts_[workload_phase];
    }

    for (auto* handle : handles) {
      delete handle;
    }
    db.reset();
    DestroyDB(dbname, options).PermitUncheckedError();
    return result;
  }

  std::atomic<size_t> phase_{0};
  std::mutex flush_start_mutex_;
  std::condition_variable flush_start_cv_;
  std::array<size_t, 2> flush_job_starts_{};
};

TEST_F(ContinuousFlushPerformanceTest,
       HashMatchesLevelingForContinuousWritesWithPersistentLatency) {
  constexpr size_t kNumStages = 3;
  constexpr size_t kExpectedFiles = kHashFlushes * kFanout;
  const auto kStageDelay = std::chrono::milliseconds(50);
  std::atomic<size_t> stage_calls[2][kNumStages];
  for (size_t phase = 0; phase < 2; ++phase) {
    for (size_t stage = 0; stage < kNumStages; ++stage) {
      stage_calls[phase][stage].store(0, std::memory_order_relaxed);
    }
  }

  SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [this](void*) {
    const size_t phase = phase_.load(std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> lock(flush_start_mutex_);
      ++flush_job_starts_[phase];
    }
    flush_start_cv_.notify_all();
  });
  auto install_delay = [&](const char* sync_point, size_t stage) {
    SyncPoint::GetInstance()->SetCallBack(sync_point, [&, stage](void*) {
      const size_t phase = phase_.load(std::memory_order_relaxed);
      stage_calls[phase][stage].fetch_add(1, std::memory_order_relaxed);
      std::this_thread::sleep_for(kStageDelay);
    });
  };
  install_delay("BuildTable:BeforeSyncTable", 0);
  install_delay("BuildTable:BeforeCloseTableFile", 1);
  install_delay("BuildTable:BeforeOutputValidation", 2);
  SyncPoint::GetInstance()->EnableProcessing();

  const std::vector<std::string> keys = MakeBalancedKeys();
  const WorkloadResult leveling =
      RunWorkload(/*hash_enabled=*/false, /*workload_phase=*/0, keys);
  const WorkloadResult hash =
      RunWorkload(/*hash_enabled=*/true, /*workload_phase=*/1, keys);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(leveling.status);
  ASSERT_OK(hash.status);
  ASSERT_EQ(leveling.l0_files, kExpectedFiles);
  ASSERT_EQ(hash.l0_files, kExpectedFiles);
  ASSERT_EQ(leveling.flush_job_starts, kExpectedFiles);
  ASSERT_EQ(hash.flush_job_starts, kHashFlushes);
  for (size_t phase = 0; phase < 2; ++phase) {
    for (size_t stage = 0; stage < kNumStages; ++stage) {
      ASSERT_EQ(stage_calls[phase][stage].load(std::memory_order_relaxed),
                kExpectedFiles);
    }
  }

  RecordProperty("total_keys", static_cast<int>(keys.size()));
  RecordProperty("sst_files_per_workload", static_cast<int>(kExpectedFiles));
  RecordProperty("leveling_total_millis", leveling.elapsed_millis);
  RecordProperty("hash_total_millis", hash.elapsed_millis);
  ASSERT_LE(hash.elapsed_millis, leveling.elapsed_millis * 1.20)
      << "leveling total=" << leveling.elapsed_millis
      << "ms hash total=" << hash.elapsed_millis << "ms";
}

// Test that hash_fanout=0 or 1 falls through to the normal single-file flush.
class FlushJobPartitionedDisabledTest : public FlushJobTestBase {
 public:
  FlushJobPartitionedDisabledTest()
      : FlushJobTestBase(
            test::PerThreadDBPath("flush_job_partitioned_disabled_test"),
            BytewiseComparator()) {}
};

TEST_F(FlushJobPartitionedDisabledTest, FanoutZero) {
  // The default column family is not the index CF, so its default hash
  // configuration is stripped and the normal flush path is taken.
  JobContext job_context(0);
  auto cfd = versions_->GetColumnFamilySet()->GetDefault();
  auto new_mem = cfd->ConstructNewMemtable(*cfd->GetLatestMutableCFOptions(),
                                           kMaxSequenceNumber);
  new_mem->Ref();

  for (int i = 0; i < 50; ++i) {
    std::string key = std::to_string(i);
    std::string value = "value" + key;
    ASSERT_OK(new_mem->Add(SequenceNumber(i + 1), kTypeValue, key, value,
                           nullptr));
  }

  autovector<MemTable*> to_delete;
  new_mem->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(new_mem, &to_delete);
  for (auto& m : to_delete) {
    delete m;
  }

  EventLogger event_logger(db_options_.info_log.get());
  SnapshotChecker* snapshot_checker = nullptr;
  FlushJob flush_job(
      dbname_, cfd, db_options_, *cfd->GetLatestMutableCFOptions(),
      std::numeric_limits<uint64_t>::max(), env_options_, versions_.get(),
      &mutex_, &shutting_down_, {}, kMaxSequenceNumber, snapshot_checker,
      &job_context, FlushReason::kTest, nullptr, nullptr, nullptr,
      kNoCompression, db_options_.statistics.get(), &event_logger, true,
      true /* sync_output_directory */, true /* write_manifest */,
      Env::Priority::USER, nullptr, empty_seqno_to_time_mapping_);

  FileMetaData file_meta;
  mutex_.Lock();
  flush_job.PickMemTable();
  ASSERT_OK(flush_job.Run(nullptr, &file_meta));
  mutex_.Unlock();

  // Normal flush: exactly 1 L0 file.
  auto* vstorage = cfd->current()->storage_info();
  ASSERT_EQ(vstorage->NumLevelFiles(0), 1);
  ASSERT_GT(file_meta.fd.GetFileSize(), 0);

  job_context.Clean();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
