#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "mockcpp/mockcpp.hpp"

#include "fine_meta_revert.h"
#include "roach_agent.h"
#include "gauss_libpq.h"
#include "json.h"
#include "error_codes.h"
#include "file_utils.h"
#include "ut_roach_log.h"
#include "roach_common.h"
#include "roach_common_config.h"

#include <fstream>
#include <filesystem>
#include <string>

using namespace fineGrained;

static const char *g_snapshotTestDir = "ut_meta_revert_test_dir";

static void RemoveTestDir()
{
    std::filesystem::remove_all(g_snapshotTestDir);
}

static void CreateTestDir()
{
    RemoveTestDir();
    std::filesystem::create_directory(g_snapshotTestDir);
}

static void WriteSnapshotFile(const char *dir, const char *content)
{
    std::string filePath = std::string(dir) + "/snapshot.info";
    std::ofstream ofs(filePath, std::ios::trunc);
    ofs << content;
    ofs.close();
}

static void InitTestGlobals()
{
    globals = (ROACH_GLOBALS *)rchMalloc(sizeof(ROACH_GLOBALS));
    memset(globals, 0, sizeof(ROACH_GLOBALS));
    globals->operation = BACKUP;
    globals->bkpKey = STRDUP("20240514_153252");

    clioptions.userName = STRDUP("gaussdb");

    RAGENT_GLOBALS *lAgent = (RAGENT_GLOBALS *)rchMalloc(sizeof(RAGENT_GLOBALS));
    memset(lAgent, 0, sizeof(RAGENT_GLOBALS));
    lAgent->coordPort = 5432;
    errno_t rc = strcpy_s(lAgent->hostname, HOST_NAME_MAX, "localhost");
    securec_check_c(rc, "", "");
    agentGlobals = lAgent;
}

static void FreeTestGlobals()
{
    if (agentGlobals != NULL) {
        FREE(agentGlobals);
        agentGlobals = NULL;
    }
    if (globals != NULL) {
        if (globals->bkpKey != NULL) {
            FREE(globals->bkpKey);
        }
        FREE(globals);
        globals = NULL;
    }
    if (clioptions.userName != NULL) {
        FREE(clioptions.userName);
        clioptions.userName = NULL;
    }
}

static PGresult g_fakeResult;
static int g_fakeRowCnt = 0;
static const char *g_fakeValues[4] = {"0", "12345", "2024-01-01 00:00:00", "100"};

static int FakePQntuples(const PGresult *res)
{
    return g_fakeRowCnt;
}

static char *FakePQgetvalue(const PGresult *res, int tup_num, int field_num)
{
    if (tup_num < 0 || tup_num >= g_fakeRowCnt || field_num < 0 || field_num >= 4) {
        return const_cast<char *>("");
    }
    return const_cast<char *>(g_fakeValues[field_num]);
}

static ERROR_CODE FakeCreateGaussConnSuccess(const char *pDbName, uint32_t port, const char *usrName,
    const char *hostname, char *passwd, GSCONN **conn, bool IsMaintenanceMode)
{
    *conn = (GSCONN *)rchMalloc(sizeof(GSCONN));
    memset(*conn, 0, sizeof(GSCONN));
    (*conn)->result = &g_fakeResult;
    (*conn)->port = (int32_t)port;
    return EC_SUCCESS;
}

static ERROR_CODE FakeCreateGaussConnFail(const char *pDbName, uint32_t port, const char *usrName,
    const char *hostname, char *passwd, GSCONN **conn, bool IsMaintenanceMode)
{
    *conn = NULL;
    return EC_UNKNOWN_INTERNAL_ERROR;
}

static void FakeDestroyGaussConn(GSCONN **conn)
{
    if (conn != NULL && *conn != NULL) {
        FREE(*conn);
        *conn = NULL;
    }
}

static void FakeGsCloseStmt(GSCONN *conn)
{
}

static ERROR_CODE FakeGsExecuteSuccess(GSCONN *gauss, const char *query, int nParams,
    const char *const *paramValues, SqlOption *sqlOption, bool ignoreRetry)
{
    return EC_SUCCESS;
}

static ERROR_CODE FakeGsExecuteFail(GSCONN *gauss, const char *query, int nParams,
    const char *const *paramValues, SqlOption *sqlOption, bool ignoreRetry)
{
    return EC_UNKNOWN_INTERNAL_ERROR;
}

TEST(MetaSnapshotTest, TestSaveSnapshotInfo_Normal)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    MetaSnapshot snapshot;

    MOCKER(CreateGaussConn).stubs().will(invoke(FakeCreateGaussConnSuccess));
    MOCKER(DestroyGaussConn).stubs().will(invoke(FakeDestroyGaussConn));
    MOCKER(GsCloseStmt).stubs().will(invoke(FakeGsCloseStmt));
    MOCKER(GsExecuteWithRetry).stubs().will(invoke(FakeGsExecuteSuccess));
    MOCKER(PQntuples).stubs().will(invoke(FakePQntuples));
    MOCKER(PQgetvalue).stubs().will(invoke(FakePQgetvalue));

    g_fakeRowCnt = 1;
    g_fakeValues[0] = "100";
    g_fakeValues[1] = "67890";
    g_fakeValues[2] = "2024-09-06 12:00:00";
    g_fakeValues[3] = "200";

    ERROR_CODE ec = snapshot.SaveSnapshotInfo(g_snapshotTestDir);
    EXPECT_EQ(ec, EC_SUCCESS);

    std::string filePath = std::string(g_snapshotTestDir) + "/snapshot.info";
    EXPECT_TRUE(std::filesystem::exists(filePath));

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestSaveSnapshotInfo_QueryFallback)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    MetaSnapshot snapshot;

    snapshot.m_metaRevertInfo.vwOid = 100;
    snapshot.m_metaRevertInfo.barrierCsn = 99999;
    snapshot.m_metaRevertInfo.lastQueryTime = "2024-09-06 12:00:00";
    snapshot.m_metaRevertInfo.oldestXmin = 200;

    ERROR_CODE ec = snapshot.SaveSnapshotInfo(g_snapshotTestDir);
    EXPECT_EQ(ec, EC_SUCCESS);

    std::string filePath = std::string(g_snapshotTestDir) + "/snapshot.info";
    EXPECT_TRUE(std::filesystem::exists(filePath));

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestSaveSnapshotInfo_ConnFail)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    MetaSnapshot snapshot;

    MOCKER(CreateGaussConn).stubs().will(invoke(FakeCreateGaussConnFail));
    MOCKER(DestroyGaussConn).stubs().will(invoke(FakeDestroyGaussConn));

    ERROR_CODE ec = snapshot.SaveSnapshotInfo(g_snapshotTestDir);
    EXPECT_EQ(ec, EC_UNKNOWN_INTERNAL_ERROR);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestSaveSnapshotInfo_NoSubscriptionRecord)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    MetaSnapshot snapshot;

    MOCKER(CreateGaussConn).stubs().will(invoke(FakeCreateGaussConnSuccess));
    MOCKER(DestroyGaussConn).stubs().will(invoke(FakeDestroyGaussConn));
    MOCKER(GsCloseStmt).stubs().will(invoke(FakeGsCloseStmt));
    MOCKER(GsExecuteWithRetry).stubs().will(invoke(FakeGsExecuteSuccess));
    MOCKER(PQntuples).stubs().will(invoke(FakePQntuples));
    MOCKER(PQgetvalue).stubs().will(invoke(FakePQgetvalue));

    g_fakeRowCnt = 0;

    ERROR_CODE ec = snapshot.SaveSnapshotInfo(g_snapshotTestDir);
    EXPECT_EQ(ec, EC_UNKNOWN_INTERNAL_ERROR);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBarrierCsnFromSnapshotInfo_Normal)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    const char *jsonContent = "{\"vw_oid\":100,\"barrierCsn\":67890,"
        "\"last_query_time\":\"2024-09-06 12:00:00\",\"oldest_xmin\":200}";
    WriteSnapshotFile(g_snapshotTestDir, jsonContent);

    CommitSeqNo barrierCsn = 0;
    ERROR_CODE ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, barrierCsn);
    EXPECT_EQ(ec, EC_SUCCESS);
    EXPECT_EQ(barrierCsn, (CommitSeqNo)67890);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBackupViewFromSnapshotInfo_Normal)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();
    WriteSnapshotFile(g_snapshotTestDir,
        "{\"barrierCsn\":67890,\"oldest_xmin\":200}");

    CommitSeqNo csn = 0;
    TransactionId xmin = 0;
    ERROR_CODE ec = MetaSnapshot::GetBackupViewFromSnapshotInfo(g_snapshotTestDir, csn, xmin);
    EXPECT_EQ(ec, EC_SUCCESS);
    EXPECT_EQ(csn, (CommitSeqNo)67890);
    EXPECT_EQ(xmin, (TransactionId)200);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBackupViewFromSnapshotInfo_RejectsMissingOrZeroXmin)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    const char *invalidViews[] = {
        "{\"barrierCsn\":67890}",
        "{\"barrierCsn\":67890,\"oldest_xmin\":0}",
        "{\"barrierCsn\":0,\"oldest_xmin\":200}"
    };
    for (const char *content : invalidViews) {
        WriteSnapshotFile(g_snapshotTestDir, content);
        CommitSeqNo csn = 123;
        TransactionId xmin = 456;
        ERROR_CODE ec = MetaSnapshot::GetBackupViewFromSnapshotInfo(g_snapshotTestDir, csn, xmin);
        EXPECT_EQ(ec, EC_JSON_INVALID_VALUE);
        EXPECT_EQ(csn, (CommitSeqNo)123);
        EXPECT_EQ(xmin, (TransactionId)456);
    }

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBarrierCsnDoesNotRequireXmin)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();
    WriteSnapshotFile(g_snapshotTestDir, "{\"barrierCsn\":67890}");

    CommitSeqNo csn = 0;
    ERROR_CODE ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, csn);
    EXPECT_EQ(ec, EC_SUCCESS);
    EXPECT_EQ(csn, (CommitSeqNo)67890);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBarrierCsnFromSnapshotInfo_FileNotExist)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    CommitSeqNo barrierCsn = 0;
    ERROR_CODE ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, barrierCsn);
    EXPECT_EQ(ec, EC_FILE_NOT_EXIST);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBarrierCsnFromSnapshotInfo_InvalidJson)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    const char *invalidJson = "not a valid json {{{";
    WriteSnapshotFile(g_snapshotTestDir, invalidJson);

    CommitSeqNo barrierCsn = 0;
    ERROR_CODE ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, barrierCsn);
    EXPECT_EQ(ec, EC_JSON_INVALID_FORMAT);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestGetBarrierCsnFromSnapshotInfo_MissingBarrierCsn)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    const char *jsonNoCsn = "{\"vw_oid\":100,\"last_query_time\":\"2024-09-06\","
        "\"oldest_xmin\":200}";
    WriteSnapshotFile(g_snapshotTestDir, jsonNoCsn);

    CommitSeqNo barrierCsn = 0;
    ERROR_CODE ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, barrierCsn);
    EXPECT_EQ(ec, EC_JSON_INVALID_VALUE);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestBuildSnapshotJson_Normal)
{
    InitMockFileLog();
    InitTestGlobals();

    MetaSnapshot snapshot;

    MOCKER(CreateGaussConn).stubs().will(invoke(FakeCreateGaussConnSuccess));
    MOCKER(DestroyGaussConn).stubs().will(invoke(FakeDestroyGaussConn));
    MOCKER(GsCloseStmt).stubs().will(invoke(FakeGsCloseStmt));
    MOCKER(GsExecuteWithRetry).stubs().will(invoke(FakeGsExecuteSuccess));
    MOCKER(PQntuples).stubs().will(invoke(FakePQntuples));
    MOCKER(PQgetvalue).stubs().will(invoke(FakePQgetvalue));

    g_fakeRowCnt = 1;
    g_fakeValues[0] = "100";
    g_fakeValues[1] = "67890";
    g_fakeValues[2] = "2024-09-06 12:00:00";
    g_fakeValues[3] = "200";

    snapshot.QueryFromSubscription();

    char *jsonStr = NULL;
    uint32_t jsonStrLen = 0;
    ERROR_CODE ec = snapshot.BuildSnapshotJson(&jsonStr, &jsonStrLen);
    EXPECT_EQ(ec, EC_SUCCESS);
    ASSERT_TRUE(jsonStr != NULL);
    EXPECT_TRUE(jsonStrLen > 0);

    std::string jsonResult(jsonStr, jsonStrLen);
    EXPECT_TRUE(jsonResult.find("vw_oid") != std::string::npos);
    EXPECT_TRUE(jsonResult.find("barrierCsn") != std::string::npos);
    EXPECT_TRUE(jsonResult.find("last_query_time") != std::string::npos);
    EXPECT_TRUE(jsonResult.find("oldest_xmin") != std::string::npos);

    FREE(jsonStr);
    GlobalMockObject::verify();
    FreeTestGlobals();
}

TEST(MetaSnapshotTest, TestSaveAndLoadSnapshot_RoundTrip)
{
    InitMockFileLog();
    InitTestGlobals();
    CreateTestDir();

    MetaSnapshot snapshot;

    MOCKER(CreateGaussConn).stubs().will(invoke(FakeCreateGaussConnSuccess));
    MOCKER(DestroyGaussConn).stubs().will(invoke(FakeDestroyGaussConn));
    MOCKER(GsCloseStmt).stubs().will(invoke(FakeGsCloseStmt));
    MOCKER(GsExecuteWithRetry).stubs().will(invoke(FakeGsExecuteSuccess));
    MOCKER(PQntuples).stubs().will(invoke(FakePQntuples));
    MOCKER(PQgetvalue).stubs().will(invoke(FakePQgetvalue));

    g_fakeRowCnt = 1;
    g_fakeValues[0] = "100";
    g_fakeValues[1] = "99999";
    g_fakeValues[2] = "2024-09-06 12:00:00";
    g_fakeValues[3] = "300";

    ERROR_CODE ec = snapshot.SaveSnapshotInfo(g_snapshotTestDir);
    EXPECT_EQ(ec, EC_SUCCESS);

    CommitSeqNo loadedCsn = 0;
    ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(g_snapshotTestDir, loadedCsn);
    EXPECT_EQ(ec, EC_SUCCESS);
    EXPECT_EQ(loadedCsn, (CommitSeqNo)99999);

    GlobalMockObject::verify();
    RemoveTestDir();
    FreeTestGlobals();
}
