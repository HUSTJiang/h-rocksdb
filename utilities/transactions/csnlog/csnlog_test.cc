//  Copyright (c) Meta Platforms, Inc. and affiliates. All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <cassert>
#include <iostream>
#include <gtest/gtest.h>
#include "port/port.h"
#include "port/stack_trace.h"
#include "rocksdb/status.h"
#include <sys/stat.h>
#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/csnlog/slru.h"
#include "test_util/testutil.h"
#include "test_util/testharness.h"
#include "file/file_util.h"

using namespace std;
namespace ROCKSDB_NAMESPACE {
class CSNLogTest : public testing::Test {
public:
    static void SetUpTestCase()
    {
        const char *dir = "csnlog";
        /* create csnlog dir */
        EXPECT_EQ(mkdir(dir, S_IRWXU), 0);
        logger = make_shared<test::NullLogger>();
        /* init csnlog memory */
        csnlog = make_shared<CSNLOGCtlData>();
        db_options.info_log = logger;
        db_options.env = Env::Default();
        csnlog->Init(dir, &db_options);
        BootStrapCSNLOG();
        StartupCSNLOG(100);
    }

    static void TearDownTestCase()
    {
        /* remove csnlog dir */
        //EXPECT_EQ(rmdir("csnlog"), 0);
    }

    static void BootStrapCSNLOG(void)
    {
        csnlog->BootStrapCSNLOG();
    }

    static void StartupCSNLOG(uint64_t lsn)
    {
        csnlog->StartupCSNLOG(lsn);
    }

    static Status CSNLogSetCommitSeqNo(uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn)
    {
        return csnlog->CSNLogSetCommitSeqNo(lsnarray, arraylen, csn);
    }

    static CommitSequenceNumber CSNLogGetCommitSeqNo(uint64_t lsn)
    {
        CommitSequenceNumber csn = 0;
        csnlog->CSNLogGetCommitSeqNo(lsn, csn);

        return csn;
    }

    static void ShutdownCSNLOG(void)
    {
        csnlog->ShutdownCSNLOG();
    }

    static void CheckPointCSNLOG(void)
    {
        csnlog->CheckPointCSNLOG();
    }

    static void ExtendCSNLOG(uint64_t newestlsn)
    {
        csnlog->ExtendCSNLOG(newestlsn);
    }

    static void TruncateCSNLOG(uint64_t oldestlsn)
    {
        csnlog->TruncateCSNLOG(oldestlsn);
    }

protected:
    static shared_ptr<CSNLOGCtlData> csnlog;
    static shared_ptr<Logger> logger;
    static DBOptions db_options;
};

shared_ptr<CSNLOGCtlData> CSNLogTest::csnlog;
shared_ptr<Logger> CSNLogTest::logger;
DBOptions CSNLogTest::db_options;

TEST_F(CSNLogTest, CSNInsertTest) {
    size_t arraylen = 10;
    uint64_t lsn, csn;
    uint64_t lsnarray[arraylen];
    for (size_t i = 1 ; i <= 5; i++) {
        lsn = 2000 * i;
        csn = 1000 * i;
        for (size_t j = 0; j < arraylen; j++) {
            lsnarray[j] = lsn + j + 1;
        }
        CSNLogSetCommitSeqNo(lsnarray, arraylen, csn);
    }

    for (size_t i = 1 ; i <= 5; i++) {
        lsn = 2000 * i;
        csn = 1000 * i;
        for (size_t j = 0; j < arraylen; j++) {
            EXPECT_EQ(CSNLogGetCommitSeqNo(lsn + j + 1), csn);
        }
    }

    CheckPointCSNLOG();
}

TEST_F(CSNLogTest, CSNExtendTest) {
    uint64_t lsn = 2*1024*1024;

    ExtendCSNLOG(lsn+1);
    ExtendCSNLOG(2*lsn+1);

    uint64_t csn = 1024*1024;
    int arraylen = 10;
    uint64_t lsnarray[arraylen];

    for (int j = 0; j < arraylen; j++) {
        lsnarray[j] = lsn + j*1024 + 1;
    }
    CSNLogSetCommitSeqNo(lsnarray, arraylen, csn);

    for (int j = 0; j < arraylen; j++) {
        EXPECT_EQ(CSNLogGetCommitSeqNo(lsn + j*1024 + 1), csn);
    }

    CheckPointCSNLOG();
}

TEST_F(CSNLogTest, CSNTruncateTest)
{
    TruncateCSNLOG(4*1024*1024);
}

TEST_F(CSNLogTest, DISABLED_CSNReadFromFileTest)
{
    /* Restart csnlog memory */
    csnlog = make_shared<CSNLOGCtlData>();

    uint64_t lsn = 2*1024*1024;
    uint64_t csn = 1024*1024;
    int arraylen = 10;
    uint64_t lsnarray[arraylen];

    for (int j = 0; j < arraylen; j++) {
        EXPECT_EQ(CSNLogGetCommitSeqNo(lsn + j*1024 + 1), csn);
    }
}

TEST(CSNLog, Recover)
{
    auto getFileName = [] (const std::string& fname) {
      auto filename = fname.substr(fname.find_last_of(kFilePathSeparator) + 1);
      // workaround only for Windows that the file path could contain both
      // Windows FilePathSeparator and '/'
      filename = filename.substr(filename.find_last_of('/') + 1);
      return filename;
    };

    Env *env = Env::Default();
    Status s;

    const char *dir = "csnlog";
    ASSERT_OK(DestroyDir(env, dir));
    ASSERT_OK(env->CreateDir(dir));

    shared_ptr<CSNLOGCtlData> csnlog = make_shared<CSNLOGCtlData>();
    /* init csnlog memory */
    DBOptions db_options;
    db_options.info_log = make_shared<test::NullLogger>();
    db_options.env = env;
    csnlog->Init(dir, &db_options);
    csnlog->BootStrapCSNLOG();

    /* make lsn > csn log segment file size */
    uint64_t lsn = SLRU_PAGES_PER_SEGMENT * CSNLOG_PER_PAGE + 100;
    uint64_t page_no = lsn / CSNLOG_PER_PAGE;
    uint64_t next_extend_max_page = (page_no + 32) & (~(32 - 1));

    uint64_t next_extend_max_lsn = next_extend_max_page * CSNLOG_PER_PAGE - 1;
    csnlog->ExtendCSNLOG(lsn);

    CommitSequenceNumber csn = 1001;
    s = csnlog->CSNLogSetCommitSeqNo(&lsn, 1, csn);

    CommitSequenceNumber get_csn = 0;
    ASSERT_OK(csnlog->CSNLogGetCommitSeqNo(lsn, get_csn));
    ASSERT_EQ(csn, get_csn);

    csnlog->ShutdownCSNLOG();
    
    std::vector<std::string> csn_log_segment_files;
    ASSERT_OK(env->GetChildren(dir, &csn_log_segment_files));
    ASSERT_EQ(csn_log_segment_files.size(), 2);

    std::sort(csn_log_segment_files.begin(), csn_log_segment_files.end());
    char path[256];
    SlruCtlData::SlruFilePath(path, dir, 0);
    ASSERT_EQ(csn_log_segment_files[0], getFileName(path));

    SlruCtlData::SlruFilePath(path, dir, page_no / SLRU_PAGES_PER_SEGMENT);
    ASSERT_EQ(csn_log_segment_files[1], getFileName(path));

    // reset csnlog memeory
    csnlog = make_shared<CSNLOGCtlData>();
    csnlog->Init(dir, &db_options);
    uint64_t max_written_lsn = 0;
    ASSERT_OK(csnlog->RecoverMaxWrittenLsn(max_written_lsn));
    ASSERT_EQ(max_written_lsn, next_extend_max_lsn);
    csnlog->StartupCSNLOG(max_written_lsn);

    ASSERT_OK(csnlog->CSNLogGetCommitSeqNo(lsn, get_csn));
    ASSERT_EQ(csn, get_csn);

    csnlog->ShutdownCSNLOG();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
