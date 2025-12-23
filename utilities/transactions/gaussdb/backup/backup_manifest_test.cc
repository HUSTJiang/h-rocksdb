#include <algorithm>
#include <random>
#include <string>

#include "db/db_impl/db_impl.h"
#include "db/db_test_util.h"
#include "env/mock_env.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/convenience.h"
#include "rocksdb/file_system.h"
#include "rocksdb/gaussdb/lsm_backup_manifest_applyer.h"
#include "table/block_based/block_based_table_factory.h"
#include "table/mock_table.h"
#include "table/unique_id_impl.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/string_util.h"
#include "utilities/transactions/gaussdb/backup/backup_manifest_applyer.h"
#include "utilities/transactions/transaction_test.h"

namespace ROCKSDB_NAMESPACE {
static int kLSN = 100000;  // 模拟全局lsn号
int RandomNum(const int begin, const int end) {
  std::random_device rd;
  // 使用随机数生成器初始化一个Mersenne Twister随机数生成器
  std::mt19937 gen(rd());
  // 创建一个生成0到99之间的随机整数的分布
  std::uniform_int_distribution<> dis(begin, end);
  // 生成随机数
  int random_number = dis(gen);
  // 输出随机数
  return random_number;
}
void AppendXlogLsnEncodeTo(std::string& record, bool write_lsn) {
  if (write_lsn) {
    VersionEdit::AppendXlogLsnEncodeTo(&record, kLSN++);
  }
}

class ManifestFileCreator {
 public:
  ManifestFileCreator(Env* env, const std::string& dbname)
      : options_(),
        db_options_(options_),
        cf_options_(options_),
        immutable_options_(db_options_, cf_options_),
        mutable_cf_options_(cf_options_),
        block_based_table_options_(),
        table_factory_(std::make_shared<BlockBasedTableFactory>(
            block_based_table_options_)),
        internal_comparator_(
            std::make_shared<InternalKeyComparator>(options_.comparator)),
        env_(env),
        dbname_(dbname) {
    fs_ = env_->GetFileSystem();
    EXPECT_OK(fs_->CreateDirIfMissing(dbname_, IOOptions(), nullptr));
    db_options_.db_paths.emplace_back(dbname_,
                                      std::numeric_limits<uint64_t>::max());
    options_.env = env_;
    db_options_.env = env_;
    db_options_.fs = fs_;
    immutable_options_.env = env_;
    immutable_options_.fs = fs_;
    immutable_options_.clock = env_->GetSystemClock().get();
  }

  void AddNewCfManifest(const std::vector<std::string>& cf_names,
                        std::vector<ColumnFamilyDescriptor>* column_families,
                        SequenceNumber* last_seqno,
                        std::unique_ptr<log::Writer>* log_writer,
                        uint64_t filenum) {
    assert(column_families != nullptr);
    assert(last_seqno != nullptr);
    assert(log_writer != nullptr);
    cf_options_.table_factory = table_factory_;
    Status s;
    for (const auto& cf_name : cf_names) {
      column_families->emplace_back(cf_name, cf_options_);
      if (cf_name == kDefaultColumnFamilyName) {
        continue;
      }
      VersionEdit new_cf;
      new_cf.AddColumnFamily(cf_name);
      new_cf.SetColumnFamily(cf_id_);
      std::string record;
      ASSERT_TRUE(new_cf.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);

      VersionEdit cf_files;
      cf_files.SetColumnFamily(cf_id_);
      cf_files.SetLogNumber(0);
      record.clear();
      ASSERT_TRUE(cf_files.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);
      ++cf_id_;
    }
    {
      VersionEdit edit;
      edit.SetNextFile(7);
      edit.SetLastSequence(*last_seqno);
      std::string record;
      ASSERT_TRUE(edit.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);
    }
    (*last_seqno)++;
  }
  void InitCfId() { cf_id_ = 1; }
  void PrepareManifest(std::vector<ColumnFamilyDescriptor>* column_families,
                       SequenceNumber* last_seqno,
                       std::unique_ptr<log::Writer>* log_writer,
                       uint64_t filenum = 1) {
    InitCfId();
    assert(column_families != nullptr);
    assert(last_seqno != nullptr);
    assert(log_writer != nullptr);
    const std::string manifest = DescriptorFileName(dbname_, filenum);
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<WritableFileWriter> file_writer;
    Status s = WritableFileWriter::Create(
        fs, manifest, fs->OptimizeForManifestWrite(env_options_), &file_writer,
        nullptr);
    ASSERT_OK(s);
    log_writer->reset(new log::Writer(std::move(file_writer), 0, false));
    VersionEdit new_db;
    if (db_options_.write_dbid_to_manifest) {
      DBOptions tmp_db_options;
      tmp_db_options.env = env_;
      std::unique_ptr<DBImpl> impl(new DBImpl(tmp_db_options, dbname_));
      std::string db_id;
      impl->GetDbIdentityFromIdentityFile(&db_id);
      new_db.SetDBId(db_id);
    }
    {
      std::string record;
      ASSERT_TRUE(new_db.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);
    }

    cf_options_.table_factory = table_factory_;
    const std::vector<std::string> cf_names = {
        kDefaultColumnFamilyName, kColumnFamilyName1, kColumnFamilyName2,
        kColumnFamilyName3};
    for (const auto& cf_name : cf_names) {
      column_families->emplace_back(cf_name, cf_options_);
      if (cf_name == kDefaultColumnFamilyName) {
        continue;
      }
      VersionEdit new_cf;
      new_cf.AddColumnFamily(cf_name);
      new_cf.SetColumnFamily(cf_id_);
      std::string record;
      ASSERT_TRUE(new_cf.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);

      VersionEdit cf_files;
      cf_files.SetColumnFamily(cf_id_);
      cf_files.SetLogNumber(0);
      record.clear();
      ASSERT_TRUE(cf_files.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);
      ++cf_id_;
    }
    SequenceNumber seq = 2;
    {
      VersionEdit edit;
      edit.SetNextFile(7);
      edit.SetLastSequence(seq);
      std::string record;
      ASSERT_TRUE(edit.EncodeTo(&record));
      AppendXlogLsnEncodeTo(record, write_lsn_);
      s = (*log_writer)->AddRecord(record);
      ASSERT_OK(s);
    }
    *last_seqno = seq + 1;
  }
  struct SstInfo {
    uint64_t file_number;
    std::string column_family;
    std::string key;  // the only key
    int level = 0;
    uint64_t epoch_number;
    SstInfo(uint64_t file_num, const std::string& cf_name,
            const std::string& _key,
            uint64_t _epoch_number = kUnknownEpochNumber)
        : SstInfo(file_num, cf_name, _key, 0, _epoch_number) {}
    SstInfo(uint64_t file_num, const std::string& cf_name,
            const std::string& _key, int lvl,
            uint64_t _epoch_number = kUnknownEpochNumber)
        : file_number(file_num),
          column_family(cf_name),
          key(_key),
          level(lvl),
          epoch_number(_epoch_number) {}
  };

  // This method updates last_sequence_.
  void WriteFileAdditionAndDeletionToManifest(
      uint32_t cf, const std::vector<std::pair<int, FileMetaData>>& added_files,
      const std::vector<std::pair<int, uint64_t>>& deleted_files,
      SequenceNumber& last_seqno, std::unique_ptr<log::Writer>* log_writer) {
    VersionEdit edit;
    const uint64_t kBig = 1ull << 50;
    edit.SetColumnFamily(cf);
    int i = 0;
    for (const auto& elem : added_files) {
      int level = elem.first;
      edit.AddFile(level, elem.second);
      edit.SetComparatorName("foo");
      edit.SetLogNumber(kBig + 100 + i);
      edit.SetNextFile(kBig + 200 + i);
    }
    for (const auto& elem : deleted_files) {
      int level = elem.first;
      edit.DeleteFile(level, elem.second);
    }
    edit.SetLastSequence(last_seqno);
    ++last_seqno;
    assert(log_writer != nullptr);
    std::string record;
    ASSERT_TRUE(edit.EncodeTo(&record));
    AppendXlogLsnEncodeTo(record, write_lsn_);
    Status s = (*log_writer)->AddRecord(record);
    ASSERT_OK(s);
  }
  void DropColumnFamilyCommd(const uint32_t cf_id, SequenceNumber& last_seqno,
                             std::unique_ptr<log::Writer>* log_writer,
                             uint64_t filenum = 1) {
    assert(log_writer != nullptr);
    const uint64_t kBig = 1ull << 50;
    VersionEdit del_cf;
    del_cf.DropColumnFamily();
    del_cf.SetColumnFamily(cf_id);
    del_cf.SetLastSequence(last_seqno);
    del_cf.SetNextFile(kBig + 300);
    ++last_seqno;
    std::string record;
    ASSERT_TRUE(del_cf.EncodeTo(&record));
    AppendXlogLsnEncodeTo(record, write_lsn_);
    Status s = (*log_writer)->AddRecord(record);
    ASSERT_OK(s);
  }

  void SetWriteLsn(bool write_lsn) { write_lsn_ = write_lsn; }

 public:
  const static std::string kColumnFamilyName1;
  const static std::string kColumnFamilyName2;
  const static std::string kColumnFamilyName3;

 private:
  Options options_;
  ImmutableDBOptions db_options_;
  ColumnFamilyOptions cf_options_;
  ImmutableOptions immutable_options_;
  EnvOptions env_options_;
  MutableCFOptions mutable_cf_options_;

  BlockBasedTableOptions block_based_table_options_;
  std::shared_ptr<TableFactory> table_factory_;
  std::shared_ptr<InternalKeyComparator> internal_comparator_;
  Env* env_;
  std::string dbname_;
  std::shared_ptr<FileSystem> fs_;

  bool write_lsn_ = true;
  uint32_t cf_id_ = 1;  // default cf id is 0
};

const std::string ManifestFileCreator::kColumnFamilyName1 = "index";
const std::string ManifestFileCreator::kColumnFamilyName2 = "delta";
const std::string ManifestFileCreator::kColumnFamilyName3 = "cudesc";

class LsmBackupManifestApplyerTest : public testing::Test {
 public:
  LsmBackupManifestApplyerTest()
      : options_(), db_options_(options_), file_options_(options_) {}
  LsmBackupManifestApplyer* GetTestObj() { return applyer_.get(); }
  ManifestFileCreator* GetManifestCreator() { return manifest_creater_.get(); }
  virtual std::string CreateBackupPath() {
    env_->CreateDir(backup_path_);
    return backup_path_;
  }
  std::string GetCsnlogdir() { return csnlog_path_; }
  virtual std::unordered_map<std::string, uint64_t> CreatecsnlogfilePath(
      int filenum = 1) {
    std::unordered_map<std::string, uint64_t> result;
    env_->CreateDir(csnlog_path_);
    while (filenum > 0) {
      std::string file_name_base("00000000000");
      file_name_base = file_name_base + std::to_string(filenum);
      std::string file_name = csnlog_path_ + "/" + file_name_base;
      std::unique_ptr<WritableFile> file;
      env_->NewWritableFile(file_name, &file, env_options_);
      int random_number = RandomNum(1, 10);
      uint64_t file_size = 0;
      while (random_number > 0) {
        --random_number;
        file->Append("test");
        file_size += 4;
        file->Sync();
      }
      file.reset();
      result.emplace(file_name_base, file_size);
      filenum--;
    }
    return result;
  }
  void DeleteBackupPath() { DestroyDir(env_, backup_path_); }
  std::string GetObsFilePath(const std::string& bucketid) {
    return obspath_ + "/" + bucketid;
  }
  std::vector<std::string> GetCfPath() { return bucket_paths_; }
  void CheckSSTInfo(const std::vector<LSMBackupFileInfo>& sstinfos,
                    const std::unordered_map<std::string, int>& checkfilemap,
                    const std::vector<std::string>& cf_paths,
                    const uint64_t creatfiletime = 0) {
    std::vector<std::string> resultfilelist;
    for (auto sstiter : sstinfos) {
      auto mapiter = checkfilemap.find(sstiter.relative_filename);
      if (mapiter != checkfilemap.end()) {
        std::string cf_path = cf_paths[mapiter->second - 1];
        EXPECT_EQ(sstiter.directory, GetObsFilePath(cf_path));
        EXPECT_EQ(sstiter.file_creation_time, creatfiletime);
        EXPECT_EQ(sstiter.file_checksum, kUnknownFileChecksum);
        EXPECT_EQ(sstiter.file_checksum_func_name,
                  kUnknownFileChecksumFuncName);
      } else {
        EXPECT_TRUE(false) << " sst file " << sstiter.relative_filename
                           << " not found in checkfilemap";
      }
    }
  }

 protected:
  virtual void SetUp() {
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env_, &env_guard_));
    if (env_ == Env::Default() && getenv("MEM_ENV")) {
      env_guard_.reset(NewMemEnv(Env::Default()));
      env_ = env_guard_.get();
    }
    EXPECT_NE(nullptr, env_);
    db_options_.env = env_;
    std::string dbname = test::PerThreadDBPath(name_);
    obspath_ = dbname + "/" + "obs";
    backup_path_ = dbname + "/" + "backup";

    int cf_id = 1;
    for (auto bucket_path : bucket_paths_) {
      ColumnFamilyOptions cfoption;
      DbPath db1(bucket_path, 10);
      cfoption.cf_paths.emplace_back(db1);
      cf_opts_map_.emplace(cf_id, cfoption);
      cf_id++;
    }
    applyer_ = std::make_shared<LsmBackupManifestApplyer>(
        &db_options_, cf_opts_map_, file_options_, dbname, obspath_,
        backup_path_, 10);

    manifest_creater_ = std::make_shared<ManifestFileCreator>(env_, dbname);

    csnlog_path_ = dbname + "/" + "csnlog";
  }

  virtual void TearDown() {
    DeleteBackupPath();
    std::string dbname = test::PerThreadDBPath(name_);
    options_.env = env_;
    DestroyDB(dbname, options_);
  }

 protected:
  Options options_;
  DBOptions db_options_;
  FileOptions file_options_;
  std::unordered_map<uint32_t, ColumnFamilyOptions> cf_opts_map_{};
  Env* env_;
  std::shared_ptr<Env> env_guard_;
  std::string name_ = "lsm_backup_ut";
  EnvOptions env_options_;
  std::shared_ptr<LsmBackupManifestApplyer> applyer_;
  std::shared_ptr<ManifestFileCreator> manifest_creater_;
  std::string backup_path_;
  std::string obspath_;
  std::string csnlog_path_;
  std::vector<std::string> bucket_paths_{"123450", "123451", "123452", "123453",
                                         "123454", "123455", "123456", "123457",
                                         "123458", "123459"};
};

class LsmBackupManifestApplyerBaseTest : public LsmBackupManifestApplyerTest {
 public:
  LsmBackupManifestApplyerBaseTest()
      : LsmBackupManifestApplyerTest(), applyer_ptr_(nullptr) {}

  LsmBackupManifestApplyerBase* GetTestObj() { return *applyer_ptr_; }

 protected:
  virtual void SetUp() {
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env_, &env_guard_));
    if (env_ == Env::Default() && getenv("MEM_ENV")) {
      env_guard_.reset(NewMemEnv(Env::Default()));
      env_ = env_guard_.get();
    }
    EXPECT_NE(nullptr, env_);
    db_options_.env = env_;
    std::string dbname = test::PerThreadDBPath(name_);
    obspath_ = dbname + "/" + "obs";
    backup_path_ = dbname + "/" + "backup";
    int cf_id = 1;
    for (auto bucket_path : bucket_paths_) {
      ColumnFamilyOptions cfoption;
      DbPath db1(bucket_path, 10);
      cfoption.cf_paths.emplace_back(db1);
      cf_opts_map_.emplace(cf_id, cfoption);
      cf_id++;
    }
    applyer_ptr_ = std::make_shared<LsmBackupManifestApplyerBase*>();
    *applyer_ptr_ = applyer_.get();
    LsmBackupManifestApplyerBase::Create(&db_options_, cf_opts_map_,
                                         file_options_, dbname, obspath_,
                                         backup_path_, 10, applyer_ptr_.get());

    manifest_creater_ = std::make_shared<ManifestFileCreator>(env_, dbname);
    csnlog_path_ = dbname + "/" + "csnlog";
  }

  virtual void TearDown() {
    if (*applyer_ptr_ != nullptr) {
      delete *applyer_ptr_;
    }
    LsmBackupManifestApplyerTest::TearDown();
  }

 private:
  std::shared_ptr<LsmBackupManifestApplyerBase*> applyer_ptr_;
};

// manifest文件中只有cf信息，没有sst信息
TEST_F(LsmBackupManifestApplyerTest, ManifestOnlyCFInfoNosstInfo) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  XlogLsn end_lsn = kLSN + 10;
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_TRUE(sstinfos.empty());
  EXPECT_EQ(backup_path, manifestinfo.directory);
}

// manifest文件中正常存有sst信息
TEST_F(LsmBackupManifestApplyerTest, ManifestStoragesstInfoNormal) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的cf1中一次性添加5个sst文件信息，但是不实际生成sst文件
  std::vector<std::pair<int, FileMetaData>> added_files;
  std::unordered_map<std::string, int> file_names_cf_map;
  const uint64_t creatfiletime = 1ull << 50;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, creatfiletime,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }
  manifest_creator->WriteFileAdditionAndDeletionToManifest(
      /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
      last_seqno, &log_writer);

  XlogLsn end_lsn = kLSN + 15;
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;

  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));

  EXPECT_EQ(sstinfos.size(), 5);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path, creatfiletime);
  {  // check manifest info
    EXPECT_EQ(manifestinfo.relative_filename, "MANIFEST-000001");
    EXPECT_EQ(manifestinfo.directory, backup_path);
    EXPECT_NE(manifestinfo.size, 0);
    EXPECT_EQ(manifestinfo.file_type, kDescriptorFile);
  }
  // check csnloginfo info
  std::vector<LSMBackupFileInfo> csnloginfos;
  EXPECT_TRUE((applyer->GetCsnLogInfos(csnloginfos) == Status::OK()));
  EXPECT_EQ(csnloginfos.size(), 1);
  if (csnloginfos.size() > 0) {
    EXPECT_EQ(csnloginfos[0].relative_filename, "000000000001");
    EXPECT_EQ(csnloginfos[0].directory, GetCsnlogdir());
    EXPECT_EQ(csnloginfos[0].size, csnlogfilecheck["000000000001"]);
    EXPECT_EQ(csnloginfos[0].file_type, kCsnLogFile);
  }

  {  // check current info
    EXPECT_EQ(currentinfo.relative_filename, "CURRENT");
    EXPECT_EQ(currentinfo.directory, backup_path);
    EXPECT_NE(currentinfo.size, 0);
    EXPECT_EQ(currentinfo.file_type, kCurrentFile);
  }
}

// manifest文件中正常存有sst信息， 但是end_lsn是比较小的只获取其中三个sst
TEST_F(LsmBackupManifestApplyerTest, ManifestCutByEndLsn) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的cf1中分5次生成sst
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN - 2;  // 只获取其中三个sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 3);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
  EXPECT_EQ(backup_path, manifestinfo.directory);
}

// manifest文件中正常存有sst信息， 但是end_lsn是比较小的，sst都获取不到
TEST_F(LsmBackupManifestApplyerTest, ManifestCutByEndLsnButNoSSTGet) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的cf1中分5次生成sst
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN - 5;  // 所有sst都获取不到
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 0);
}

// manifest文件中正常存有3000 个 sst信息
TEST_F(LsmBackupManifestApplyerTest, ManifestStorege3000sstinfo) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的生成sst，随机分配到cf 1 2 3中，随机分配到level 0 - 9中
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 100; file_num < 3100; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    int level = RandomNum(0, 9);
    std::string smallest_ukey =
        std::to_string(level) + std::to_string(kLSN) + "a";
    std::string largest_ukey =
        std::to_string(level) + std::to_string(kLSN) + "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(level, meta);
    int cf = RandomNum(1, 3);
    file_names_cf_map.insert({MakeTableFileName(file_num), cf});
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        cf, added_files, std::vector<std::pair<int, uint64_t>>(), last_seqno,
        &log_writer);
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 3000);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
}

// manifest文件中正常存有3000 个 sst信息，通过end_lsn只得到1000个sst信息
TEST_F(LsmBackupManifestApplyerTest, ManifestStorege3000sstinfoButGet1000) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的生成sst，随机分配到cf 0 1 2 3中，随机分配到level 0 -9中
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 100; file_num < 3100; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    int level = RandomNum(0, 9);
    std::string smallest_ukey =
        std::to_string(level) + std::to_string(kLSN) + "a";
    std::string largest_ukey =
        std::to_string(level) + std::to_string(kLSN) + "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(level, meta);
    int cf = RandomNum(1, 3);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        cf, added_files, std::vector<std::pair<int, uint64_t>>(), last_seqno,
        &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), cf});
  }

  XlogLsn end_lsn = kLSN - 2000;  // 只获取1000个信息
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 1000);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
}

// manifest文件中正常存有5个sst信息，但是有些edit不带lsn
TEST_F(LsmBackupManifestApplyerTest, Manifestinfowithoutlsnpartly) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->SetWriteLsn(false);  // 参与prepare的edit都不需要写入lsn
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  manifest_creator->SetWriteLsn(true);  // 之后所有的edit都需要写入lsn
  // 在manifest文件的cf1中分5次生成sst
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 5);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
}

// manifest文件中正常存有5个sst信息，但是所有edit都不带lsn
TEST_F(LsmBackupManifestApplyerTest, ManifestinfowWithoutLsnTotally) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->SetWriteLsn(false);  // 所有edit都不需要写入lsn
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  // 在manifest文件的cf1中分5次生成sst
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 5);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
}

// 有多个manifest文件，最新的就是有效的文件
TEST_F(LsmBackupManifestApplyerTest, SomeManifestFilesLatestIsValidFile) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  std::vector<uint64_t> manifestfile_number{1, 2, 3, 4, 5};
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  for (auto iter : manifestfile_number) {
    SequenceNumber last_seqno = 0;
    std::unique_ptr<log::Writer> log_writer;
    std::vector<ColumnFamilyDescriptor> column_families;
    manifest_creator->PrepareManifest(&column_families, &last_seqno,
                                      &log_writer, iter);

    // 在manifest文件的cf1中分5次生成sst
    for (uint64_t file_num = 10; file_num < 15; ++file_num) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      std::string smallest_ukey = "a";
      std::string largest_ukey = "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(0, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
    }
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 5);
  EXPECT_EQ(backup_path, manifestinfo.directory);
  EXPECT_EQ("MANIFEST-000005", manifestinfo.relative_filename);
}

// 有多个manifest文件，MANIFEST-000003是有效的文件
TEST_F(LsmBackupManifestApplyerTest, SomeManifestFiles3rdIsValidFile) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  std::vector<uint64_t> manifestfile_number{1, 2, 3, 4, 5};
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  XlogLsn end_lsn = 0;
  for (auto iter : manifestfile_number) {
    SequenceNumber last_seqno = 0;
    std::unique_ptr<log::Writer> log_writer;
    std::vector<ColumnFamilyDescriptor> column_families;
    manifest_creator->PrepareManifest(&column_families, &last_seqno,
                                      &log_writer, iter);

    // 在manifest文件的cf1中分5次生成sst
    for (uint64_t file_num = 10; file_num < 15; ++file_num) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      std::string smallest_ukey = "a";
      std::string largest_ukey = "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(0, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
    }
    if (iter == 3) {
      end_lsn = kLSN;  // 认为第三个manifest是有效的,
                       // 这个endlsn正好等于第4个manifest开始的lsn
    }
  }

  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 5);
  EXPECT_EQ(backup_path, manifestinfo.directory);
  EXPECT_EQ("MANIFEST-000003", manifestinfo.relative_filename);
}

// 有多个manifest文件，MANIFEST-000001是有效的文件
TEST_F(LsmBackupManifestApplyerTest, SomeManifestFiles1stIsValidFile) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  std::vector<uint64_t> manifestfile_number{1, 2, 3, 4, 5};
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();
  XlogLsn end_lsn = 0;
  for (auto iter : manifestfile_number) {
    SequenceNumber last_seqno = 0;
    std::unique_ptr<log::Writer> log_writer;
    std::vector<ColumnFamilyDescriptor> column_families;
    manifest_creator->PrepareManifest(&column_families, &last_seqno,
                                      &log_writer, iter);

    // 在manifest文件的cf1中分5次生成sst
    for (uint64_t file_num = 10; file_num < 15; ++file_num) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      std::string smallest_ukey = "a";
      std::string largest_ukey = "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(0, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
    }
    // 认为第一个manifest是有效的, 这个endlsn可以取到3个有效的sst
    if (iter == 1) {
      end_lsn = kLSN - 2;
    }
  }

  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                     currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 3);
  EXPECT_EQ(backup_path, manifestinfo.directory);
  EXPECT_EQ("MANIFEST-000001", manifestinfo.relative_filename);
}

// 异常情况测试，有多个manifest文件，但是没有有效的manifest文件存在
TEST_F(LsmBackupManifestApplyerTest, ErrorCaseForNoSuitableFile) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  std::vector<uint64_t> manifestfile_number{1, 2, 3, 4, 5};
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  XlogLsn end_lsn = kLSN - 2;  // 这个lsn无法找到有效的manifest文件
  for (auto iter : manifestfile_number) {
    SequenceNumber last_seqno = 0;
    std::unique_ptr<log::Writer> log_writer;
    std::vector<ColumnFamilyDescriptor> column_families;
    manifest_creator->PrepareManifest(&column_families, &last_seqno,
                                      &log_writer, iter);

    // 在manifest文件的cf1中分5次生成sst
    for (uint64_t file_num = 10; file_num < 15; ++file_num) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      std::string smallest_ukey = "a";
      std::string largest_ukey = "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(0, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
    }
  }

  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  Status s =
      applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo, currentinfo);
  EXPECT_TRUE(s.IsNotFound());
  EXPECT_EQ(s.ToString(), "NotFound: Couldn't find the correct manifest file");
}

// 异常情况测试
// manifest文件中正常存有5个sst信息，开始的几个edit不带lsn，之后有3个带有lsn，但是第4个开始又不带了
TEST_F(LsmBackupManifestApplyerTest, ErrorCaseForIllegalEditlsn) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->SetWriteLsn(false);  // 参与prepare的edit都不需要写入lsn
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  manifest_creator->SetWriteLsn(true);  // 之后所有的edit都需要写入lsn
  // 在manifest文件的cf1中分5次生成sst
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    // error case 第4个file开始不带lsn
    if (file_num > 12) {
      manifest_creator->SetWriteLsn(false);
    }
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  Status s =
      applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo, currentinfo);
  EXPECT_TRUE(s.IsCorruption());
  std::string error_msg = s.ToString();
  bool contains_manifest =
      (error_msg.find("MANIFEST-000001") != std::string::npos);
  bool contains_106328 = (error_msg.find("106328") != std::string::npos);
  EXPECT_TRUE(contains_manifest)
      << "Expected 'MANIFEST-000001' to be in error message: '" << error_msg
      << "'";
  EXPECT_TRUE(contains_106328)
      << "Expected '106328' to be in error message: '" << error_msg << "'";
}

// 异常情况测试
// manifest文件中正常存有50个sst信息，随机存在level 1 - 2，但是level1
// 2的数据可能存在key重叠 会导致构建versionset时候报错，导致备份失败
TEST_F(LsmBackupManifestApplyerTest, ErrorCaseForVersionSetError) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  // 在manifest文件的生成sst，随机分配到level 1 - 2中
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 60; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    int level = RandomNum(1, 2);
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(level, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        1, added_files, std::vector<std::pair<int, uint64_t>>(), last_seqno,
        &log_writer);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  Status s =
      applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo, currentinfo);
  std::string error_msg = s.ToString();
  EXPECT_TRUE(s.IsCorruption()) << error_msg;
  bool contains_manifest =
      (error_msg.find("MANIFEST-000001") != std::string::npos);
  EXPECT_TRUE(contains_manifest)
      << "Expected 'MANIFEST-000001' to be in error message: '" << error_msg
      << "'";
}

// 异常情况测试
// csnlog文件不存在需要报错
TEST_F(LsmBackupManifestApplyerTest, ErrorCaseForCsnlogNotExist) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  // 不创建csnlog文件
  // std::unordered_map<std::string, uint64_t> csnlogfilecheck =
  //     CreatecsnlogfilePath();
  // 在manifest文件的cf1中一次性添加5个sst文件信息，但是不实际生成sst文件
  std::vector<std::pair<int, FileMetaData>> added_files;
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }
  manifest_creator->WriteFileAdditionAndDeletionToManifest(
      /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
      last_seqno, &log_writer);

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> csnloginfos;

  Status s = applyer->GetCsnLogInfos(csnloginfos);
  std::string error_msg = s.ToString();
  EXPECT_TRUE(s.IsNotFound()) << error_msg;
}
// 复杂情况测试
// manifest文件包含，文件添加，删除
TEST_F(LsmBackupManifestApplyerTest, ComplexityCaseDeleteSSTFile) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  // 1. 在manifest文件的cf1中分5次生成sst
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::vector<std::pair<int, FileMetaData>> added_files;
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
        last_seqno, &log_writer);
  }
  // 2. 删除其中的3个,一条edit删除
  std::vector<std::pair<int, uint64_t>> deleted_files{
      {0, 11}, {0, 13}, {0, 14}};
  manifest_creator->WriteFileAdditionAndDeletionToManifest(
      /*cf=*/1, std::vector<std::pair<int, FileMetaData>>(), deleted_files,
      last_seqno, &log_writer);
  std::unordered_map<std::string, int> file_names_cf_map;
  file_names_cf_map.insert({MakeTableFileName(10), 1});
  file_names_cf_map.insert({MakeTableFileName(12), 1});

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE(applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                    currentinfo) == Status::OK());

  EXPECT_EQ(sstinfos.size(), 2);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
}

// 复杂情况测试
// manifest文件包含，文件添加，删除, 添加column family, 删除column family
TEST_F(LsmBackupManifestApplyerTest,
       ComplexityCaseAddOrDelSSTFileAndAddOrDelCf) {
  auto applyer = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  std::unordered_map<std::string, int> file_names_cf_map;
  // {cf, {level, filenum}}
  uint64_t file_num_base = 10;
  std::vector<std::pair<int, std::pair<int, uint64_t>>> exit_files;
  // 1. 在manifest文件的cf1中生成10个sst 随机 level 0- 2
  // 在manifest文件的cf2中生成10个sst 随机 level 0- 2
  // 在manifest文件的cf3中生成20个sst 随机 level 0- 2
  std::vector<std::pair<int, int>> cf_vec_addfile{
      {/*cf*/ 1, /*sstnum*/ 10}, {2, 10}, {3, 20}};
  for (auto cf : cf_vec_addfile) {
    for (int i = 0; i < cf.second; ++i) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      int level = RandomNum(0, 2);
      int file_num = file_num_base + i;
      exit_files.emplace_back(cf.first, std::make_pair(level, file_num));
      std::string smallest_ukey =
          std::to_string(level) + std::to_string(kLSN) + "a";
      std::string largest_ukey =
          std::to_string(level) + std::to_string(kLSN) + "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(level, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          cf.first, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
      file_names_cf_map.insert({MakeTableFileName(file_num), cf.first});
    }
    file_num_base += cf.second;
  }

  // 2 删除cf 1中的5个， cf 2中不删除，cf 3中删除12个
  std::vector<std::pair<int, int>> cf_vec_delfile{
      {/*cf*/ 1, /*sstnum*/ 5}, {2, 0}, {3, 12}};
  for (auto cf : cf_vec_delfile) {
    std::vector<std::pair<int, uint64_t>> deleted_files;
    for (auto it = exit_files.begin(); it != exit_files.end();) {
      if (it->first == cf.first) {
        deleted_files.emplace_back(it->second);
        it = exit_files.erase(it);
      } else {
        ++it;
      }
      if (deleted_files.size() == cf.second) {
        break;
      }
    }
    manifest_creator->WriteFileAdditionAndDeletionToManifest(
        cf.first, std::vector<std::pair<int, FileMetaData>>(), deleted_files,
        last_seqno, &log_writer);
  }

  // 3 添加cf 4 5 name "cf4" "cf5"
  const std::vector<std::string> cf_names = {"cf4", "cf5"};
  manifest_creator->AddNewCfManifest(cf_names, &column_families, &last_seqno,
                                     &log_writer, /*manifestnum*/ 1);

  // 4. 在manifest文件的cf4中生成10个sst 随机 level 0- 2
  // 在manifest文件的cf5中生成20个sst 随机 level 0- 2
  cf_vec_addfile = {{/*cf*/ 4, /*sstnum*/ 10}, {5, 20}};
  for (auto cf : cf_vec_addfile) {
    for (int i = 0; i < cf.second; ++i) {
      std::vector<std::pair<int, FileMetaData>> added_files;
      int level = RandomNum(0, 2);
      int file_num = file_num_base + i;
      exit_files.emplace_back(cf.first, std::make_pair(level, file_num));
      std::string smallest_ukey =
          std::to_string(level) + std::to_string(kLSN) + "a";
      std::string largest_ukey =
          std::to_string(level) + std::to_string(kLSN) + "b";
      InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
      InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
      FileMetaData meta = FileMetaData(
          file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
          largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
          file_num /* epoch_number */, kUnknownFileChecksum,
          kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
      added_files.emplace_back(level, meta);
      manifest_creator->WriteFileAdditionAndDeletionToManifest(
          cf.first, added_files, std::vector<std::pair<int, uint64_t>>(),
          last_seqno, &log_writer);
      file_names_cf_map.insert({MakeTableFileName(file_num), cf.first});
    }
    file_num_base += cf.second;
  }

  // 5. 删除cf2
  manifest_creator->DropColumnFamilyCommd(2, last_seqno, &log_writer);
  for (auto it = exit_files.begin(); it != exit_files.end();) {
    if (it->first == 2) {
      it = exit_files.erase(it);
    } else {
      ++it;
    }
  }

  XlogLsn end_lsn = kLSN + 1;  // 获取所有sst
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  Status s =
      applyer->GetFileInfos(end_lsn, sstinfos, manifestinfo, currentinfo);
  std::string error_msg = s.ToString();
  EXPECT_TRUE(s == Status::OK()) << error_msg;
  // cf1  5sst + cf2 0sst + cf3 8sst + cf4 10sst + cf5 20sst
  EXPECT_EQ(sstinfos.size(), 43);
  std::vector<std::string> resultfilelist;
  for (auto iter : sstinfos) {
    resultfilelist.push_back(iter.relative_filename);
    std::sort(resultfilelist.begin(), resultfilelist.end());
  }
  std::vector<std::string> checkfilelist;
  for (auto iter : exit_files) {
    checkfilelist.push_back(MakeTableFileName(iter.second.second));
    std::sort(checkfilelist.begin(), checkfilelist.end());
  }
  EXPECT_EQ(resultfilelist, checkfilelist);
}

// 使用接口类进行调用，manifest文件中正常存有sst信息
TEST_F(LsmBackupManifestApplyerBaseTest, ManifestStoragesstInfoNormal) {
  auto applyer_ptr = GetTestObj();
  auto manifest_creator = GetManifestCreator();
  SequenceNumber last_seqno = 0;
  std::unique_ptr<log::Writer> log_writer;
  std::vector<ColumnFamilyDescriptor> column_families;
  manifest_creator->PrepareManifest(&column_families, &last_seqno, &log_writer);
  std::string backup_path = CreateBackupPath();
  std::vector<std::string> cf_path = GetCfPath();
  std::unordered_map<std::string, uint64_t> csnlogfilecheck =
      CreatecsnlogfilePath();

  // 在manifest文件的cf1中一次性添加5个sst文件信息，但是不实际生成sst文件
  std::vector<std::pair<int, FileMetaData>> added_files;
  std::unordered_map<std::string, int> file_names_cf_map;
  for (uint64_t file_num = 10; file_num < 15; ++file_num) {
    std::string smallest_ukey = "a";
    std::string largest_ukey = "b";
    InternalKey smallest_ikey(smallest_ukey, 1, ValueType::kTypeValue);
    InternalKey largest_ikey(largest_ukey, 1, ValueType::kTypeValue);
    FileMetaData meta = FileMetaData(
        file_num, /*file_path_id=*/0, /*file_size=*/12, smallest_ikey,
        largest_ikey, 0, 0, false, Temperature::kUnknown, 0, 0, 0,
        file_num /* epoch_number */, kUnknownFileChecksum,
        kUnknownFileChecksumFuncName, kNullUniqueId64x2, 0);
    added_files.emplace_back(0, meta);
    file_names_cf_map.insert({MakeTableFileName(file_num), 1});
  }
  manifest_creator->WriteFileAdditionAndDeletionToManifest(
      /*cf=*/1, added_files, std::vector<std::pair<int, uint64_t>>(),
      last_seqno, &log_writer);

  XlogLsn end_lsn = kLSN + 15;
  std::vector<LSMBackupFileInfo> sstinfos;
  LSMBackupFileInfo manifestinfo;
  std::vector<LSMBackupFileInfo> csnloginfos;
  LSMBackupFileInfo currentinfo;
  EXPECT_TRUE((applyer_ptr->GetFileInfos(end_lsn, sstinfos, manifestinfo,
                                         currentinfo) == Status::OK()));
  EXPECT_EQ(sstinfos.size(), 5);
  CheckSSTInfo(sstinfos, file_names_cf_map, cf_path);
  EXPECT_EQ(backup_path, manifestinfo.directory);
}

}  // namespace ROCKSDB_NAMESPACE
int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
