#include "gtest/gtest.h"
#include "gmock/gmock.h"
#include "mockcpp/mockcpp.hpp"

#include "fine_restore_manager.h"
#include "fine_agent.h"
#include "roach_agent.h"
#include "error_codes.h"
#include "ut_roach_log.h"
#include "roach_common.h"
#include "roach_common_config.h"
#include "roach_process.h"

using namespace fineGrained;
using ::testing::Return;

extern void writeFileLog(ROACH_LOG_LEVEL eLogLevel, const char *fileName, const char *funcName,
    uint32_t lineNo, const char *pLogMsg);
extern void writeStdOutLog(ROACH_LOG_LEVEL eLogLevel, const char *pLogMsg);
extern void removeFile(const char *filePath);

namespace fineGrained {
    ERROR_CODE PrepareCvwbackupPaths(const char *kvstoreBaseDir, const char *bucketName,
        const char *metaBaseDir, const char *metadataPrefix,
        char *localRestoreDir, char **localTarballPath, char **mediaTarballPath);
    ERROR_CODE RestoreOneBucketTableSsts(const char *kvstoreBaseDir, const char *bucketName,
        DATANODE_METADATA *dnMeta, const char *metadataPrefix, const char *metaBaseDir);
}

static void InitTestGlobals()
{
    globals = (ROACH_GLOBALS *)rchMalloc(sizeof(ROACH_GLOBALS));
    memset(globals, 0, sizeof(ROACH_GLOBALS));
    globals->operation = RESTORE;
    globals->bkpKey = STRDUP("20240514_153252");
}

static void FreeTestGlobals()
{
    if (globals != NULL) {
        if (globals->bkpKey != NULL) {
            FREE(globals->bkpKey);
        }
        FREE(globals);
        globals = NULL;
    }
}

static ERROR_CODE FakePrepareCvwbackupPathsSuccess(const char *kvstoreBaseDir, const char *bucketName,
    const char *metaBaseDir, const char *metadataPrefix,
    char *localRestoreDir, char **localTarballPath, char **mediaTarballPath)
{
    *localTarballPath = STRDUP("/tmp/local_tarball");
    *mediaTarballPath = STRDUP("/tmp/media_tarball");
    return EC_SUCCESS;
}

TEST(RestoreKVStoreBackupFiles, Normal)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;
    agentGlobals->nodeMetadata = (NODE_METADATA *)MALLOC_ZERO(sizeof(NODE_METADATA));
    agentGlobals->nodeMetadata->datanodeCount = 1;
    agentGlobals->nodeMetadata->datanodes = (DATANODE_METADATA *)MALLOC_ZERO(sizeof(DATANODE_METADATA));
    agentGlobals->nodeMetadata->datanodes[0].instanceName = STRDUP("dn_6001");
    agentGlobals->nodeMetadata->datanodes[0].localDataPath = STRDUP("/data/dn_6001");
    agentGlobals->nodeMetadata->datanodes[0].localDataNBPath = STRDUP("/data/dn_6001_nb");
    agentGlobals->cuObsTbsOid = 0;

    SHMEM_META *destShMeta = (SHMEM_META *)MALLOC_ZERO(sizeof(SHMEM_META));
    agentGlobals->destShMeta = destShMeta;

    VgroupBucketInfo vg;
    vg.vgroupId = 100;
    vg.bucketCount = 8;
    vg.dnCount = 2;
    vg.dnList.push_back("dn_6001");
    vg.dnList.push_back("dn_6002");
    agentGlobals->bucketSplitInfo.vgroupList.push_back(vg);

    RestoreManager manager;

    MOCKER(InitAgentGlobalsSmgr).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(LoadBucketInfoFile).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(isInstanceAllotedForMyProc).stubs().will(returnValue(true));
    MOCKER(GetMetadataPrefixPath).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(GetLocalMetalDir).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(RestoreOneBucketTableSsts).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(setProcessState).stubs();
    MOCKER(waitForAllProcState).stubs().will(returnValue(EC_SUCCESS));

    ERROR_CODE ec = manager.RestoreKVStoreBackupFiles(NULL);
    EXPECT_EQ(ec, EC_SUCCESS);

    agentGlobals->bucketSplitInfo.vgroupList.clear();
    FREE(agentGlobals->nodeMetadata->datanodes[0].instanceName);
    FREE(agentGlobals->nodeMetadata->datanodes[0].localDataPath);
    FREE(agentGlobals->nodeMetadata->datanodes[0].localDataNBPath);
    FREE(agentGlobals->nodeMetadata->datanodes);
    FREE(agentGlobals->nodeMetadata);
    FREE(destShMeta);
    agentGlobals->destShMeta = NULL;
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreKVStoreBackupFilesForProc, SmgrInitFail)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;
    agentGlobals->nodeMetadata = (NODE_METADATA *)MALLOC_ZERO(sizeof(NODE_METADATA));
    agentGlobals->nodeMetadata->datanodeCount = 0;
    agentGlobals->cuObsTbsOid = 0;

    RestoreManager manager;

    MOCKER(InitAgentGlobalsSmgr).stubs().will(returnValue(EC_SMGR_FAILED));

    ERROR_CODE ec = manager.RestoreKVStoreBackupFilesForProc(PARENT_PROC_SLOTID);
    EXPECT_NE(ec, EC_SUCCESS);

    FREE(agentGlobals->nodeMetadata);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreKVStoreBackupFilesForProc, LoadBucketFail)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;
    agentGlobals->nodeMetadata = (NODE_METADATA *)MALLOC_ZERO(sizeof(NODE_METADATA));
    agentGlobals->nodeMetadata->datanodeCount = 0;
    agentGlobals->cuObsTbsOid = 0;

    RestoreManager manager;

    MOCKER(InitAgentGlobalsSmgr).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(LoadBucketInfoFile).stubs().will(returnValue(EC_FILE_READ_FAILED));

    ERROR_CODE ec = manager.RestoreKVStoreBackupFilesForProc(PARENT_PROC_SLOTID);
    EXPECT_NE(ec, EC_SUCCESS);

    FREE(agentGlobals->nodeMetadata);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(PrepareKVStoreRestoreContext, Normal)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    VgroupBucketInfo vg;
    vg.vgroupId = 100;
    vg.bucketCount = 8;
    vg.dnCount = 2;
    vg.dnList.push_back("dn_6001");
    vg.dnList.push_back("dn_6002");
    agentGlobals->bucketSplitInfo.vgroupList.push_back(vg);

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    MOCKER(GetMetadataPrefixPath).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(GetLocalMetalDir).stubs().will(returnValue(EC_SUCCESS));

    char *metadataPrefix = NULL;
    char *metaBaseDir = NULL;
    std::set<uint64_t> bucketNameSet;

    ERROR_CODE ec = manager.PrepareKVStoreRestoreContext(&metadataPrefix, &metaBaseDir,
        bucketNameSet, &dnMeta);
    EXPECT_EQ(ec, EC_SUCCESS);
    EXPECT_FALSE(bucketNameSet.empty());

    FREE(dnMeta.instanceName);
    FREE(metadataPrefix);
    FREE(metaBaseDir);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(PrepareKVStoreRestoreContext, EmptyBucketSet)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    MOCKER(GetMetadataPrefixPath).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(GetLocalMetalDir).stubs().will(returnValue(EC_SUCCESS));

    char *metadataPrefix = NULL;
    char *metaBaseDir = NULL;
    std::set<uint64_t> bucketNameSet;

    ERROR_CODE ec = manager.PrepareKVStoreRestoreContext(&metadataPrefix, &metaBaseDir,
        bucketNameSet, &dnMeta);
    EXPECT_EQ(ec, EC_FG_METADATA_INVALID);

    FREE(dnMeta.instanceName);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreAllBucketsCvwbackup, Normal)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    std::set<uint64_t> bucketNameSet;
    bucketNameSet.insert(100);

    MOCKER(PrepareCvwbackupPaths).stubs().will(invoke(FakePrepareCvwbackupPathsSuccess));
    MOCKER(ReadFileFromMedia).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(DeCompressFineMetaFile).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(removeFile).stubs();

    ERROR_CODE ec = manager.RestoreAllBucketsCvwbackup("/data/kvstore", bucketNameSet,
        &dnMeta, "metaPrefix", "metaBaseDir");
    EXPECT_EQ(ec, EC_SUCCESS);

    FREE(dnMeta.instanceName);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreAllBucketsCvwbackup, OneFail)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    std::set<uint64_t> bucketNameSet;
    bucketNameSet.insert(100);

    MOCKER(PrepareCvwbackupPaths).stubs().will(invoke(FakePrepareCvwbackupPathsSuccess));
    MOCKER(ReadFileFromMedia).stubs().will(returnValue(EC_SMGR_FAILED));

    ERROR_CODE ec = manager.RestoreAllBucketsCvwbackup("/data/kvstore", bucketNameSet,
        &dnMeta, "metaPrefix", "metaBaseDir");
    EXPECT_NE(ec, EC_SUCCESS);

    FREE(dnMeta.instanceName);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreKVStoreBackupForOneDn, Normal)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    VgroupBucketInfo vg;
    vg.vgroupId = 100;
    vg.bucketCount = 8;
    vg.dnCount = 2;
    vg.dnList.push_back("dn_6001");
    vg.dnList.push_back("dn_6002");
    agentGlobals->bucketSplitInfo.vgroupList.push_back(vg);

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");
    dnMeta.localDataPath = STRDUP("/data/dn_6001");

    RestoreManager manager;

    MOCKER(GetMetadataPrefixPath).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(GetLocalMetalDir).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(RestoreOneBucketTableSsts).stubs().will(returnValue(EC_SUCCESS));

    ERROR_CODE ec = manager.RestoreKVStoreBackupForOneDn(&dnMeta, 12345);
    EXPECT_EQ(ec, EC_SUCCESS);

    FREE(dnMeta.instanceName);
    FREE(dnMeta.localDataPath);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreOneBucketCvwbackup, DownloadFail)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    MOCKER(PrepareCvwbackupPaths).stubs().will(invoke(FakePrepareCvwbackupPathsSuccess));
    MOCKER(ReadFileFromMedia).stubs().will(returnValue(EC_SMGR_FAILED));

    ERROR_CODE ec = manager.RestoreOneBucketCvwbackup("/data/kvstore", "0",
        &dnMeta, "metaPrefix", "metaBaseDir");
    EXPECT_NE(ec, EC_SUCCESS);

    FREE(dnMeta.instanceName);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}

TEST(RestoreOneBucketCvwbackup, DecompressFail)
{
    InitMockFileLog();
    InitTestGlobals();

    RAGENT_GLOBALS l_agentGlobals;
    agentGlobals = &l_agentGlobals;

    DATANODE_METADATA dnMeta;
    memset(&dnMeta, 0, sizeof(dnMeta));
    dnMeta.instanceName = STRDUP("dn_6001");

    RestoreManager manager;

    MOCKER(PrepareCvwbackupPaths).stubs().will(invoke(FakePrepareCvwbackupPathsSuccess));
    MOCKER(ReadFileFromMedia).stubs().will(returnValue(EC_SUCCESS));
    MOCKER(DeCompressFineMetaFile).stubs().will(returnValue(EC_SMGR_FAILED));
    MOCKER(removeFile).stubs();

    ERROR_CODE ec = manager.RestoreOneBucketCvwbackup("/data/kvstore", "0",
        &dnMeta, "metaPrefix", "metaBaseDir");
    EXPECT_NE(ec, EC_SUCCESS);

    FREE(dnMeta.instanceName);
    agentGlobals = NULL;
    FreeTestGlobals();
    GlobalMockObject::verify();
}
