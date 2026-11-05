/*******************************************************************************
Copyright (c) Huawei Technologies Co., Ltd. 2023-2023. All rights reserved.
FileName     : roach_agent_barrier.cpp
Version      : GaussDB(DWS)
Date         : 2023-01-18
Description  : Roach Agent Barrier file.
*******************************************************************************/
#include "roach_agent.h"
#include "roach_agent_barrier.h"
#include "roach_agent_utils.h"
#include "roach_common_config.h"
#include "fine_agent.h"
#include "fine_meta_revert.h"
#include "fine_common.h"
#include "gauss_utils.h"
#include "smgr_utils.h"
#include "storage_manager.h"
#include "file_utils.h"

typedef enum BarrierStep {
    BS_SET_CLIENT_MESSAGE = 0,
    BS_SET_STMT_TIMEOUT,
    BS_FETCH_MIN_CN,
    BS_FETCH_CUR_CN,
    BS_FETCH_CUR_TIME
} BarrierStep;

const char *issueSQL[] = {
    "SET client_min_messages = warning",
    "SET statement_timeout = 600000;",
    "SELECT min(node_name) FROM pgxc_node;",
    "SHOW pgxc_node_name;",
    "SELECT to_char(current_timestamp at time zone 'GMT', 'YYYY-MM-DD HH24:MI:SS.FF');",
    NULL
};

/* Publish one immutable view for the DN agents' later SST export phase. */
static ERROR_CODE PublishTableSstBackupSnapshot(char *bkpkey)
{
    if (!IS_META_REVERT() || !clioptions.isPhyFineGrained) {
        return EC_SUCCESS;
    }
    if (bkpkey == NULL || globals == NULL || globals->bkpKey == NULL ||
        strcmp(basename(bkpkey), basename(globals->bkpKey)) != 0) {
        LOGERROR("Table SST backup key does not match the active backup.");
        return EC_BACKUP_NOT_VALID;
    }
    char *metaDir = NULL;
    ERROR_CODE ec = GetLocalMetalDir(&metaDir, basename(bkpkey));
    if (ec != EC_SUCCESS) {
        return ec;
    }
    CommitSeqNo csn = 0;
    TransactionId xmin = 0;
    ec = fineGrained::MetaSnapshot::GetBackupViewFromSnapshotInfo(metaDir, csn, xmin);
    if (ec != EC_SUCCESS) {
        FREE(metaDir);
        return ec;
    }
    char *sourcePath = NULL;
    char *prefix = NULL;
    char *mediaPath = NULL;
    char *mediaDir = NULL;
    media::StorageManager *smgr = NULL;
    StorageConfig config;
    bool configReady = false;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &sourcePath, CONCAT_TWO_ARGS, metaDir, "snapshot.info");
    if (ec != EC_SUCCESS) goto END;
    ec = GetMetadataPrefixPath(&prefix);
    if (ec != EC_SUCCESS) goto END;
    if (clioptions.mediaType == ROACH_MEDIA_TYPE_DISK) {
        ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaDir, CONCAT_TWO_ARGS,
                                 prefix, TABLE_SST_META_DIR);
        if (ec != EC_SUCCESS) goto END;
        ec = createCompleteDir(mediaDir, S_IRWXU);
        if (ec == EC_DIR_ALREADY_EXISTS) ec = EC_SUCCESS;
        if (ec != EC_SUCCESS) goto END;
    }
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaPath, CONCAT_THREE_ARGS,
                             prefix, TABLE_SST_META_DIR, "snapshot.info");
    if (ec != EC_SUCCESS) goto END;
    ec = InitStorageConfig(&config, agentGlobals->nodeMetadata->nodeHostName);
    if (ec != EC_SUCCESS) goto END;
    configReady = true;
    smgr = media::CreateStorageManager(clioptions.mediaType, &config);
    if (smgr == NULL) {
        ec = EC_SMGR_FAILED;
        goto END;
    }
    ec = fineGrained::WriteFileToMedia(mediaPath, sourcePath, smgr);
END:
    if (smgr != NULL) media::DeleteStorageManager(smgr, ec == EC_SUCCESS);
    if (configReady) DestroyStorageConfig(&config, agentGlobals->nodeMetadata->nodeHostName);
    FREE(mediaPath);
    FREE(mediaDir);
    FREE(prefix);
    FREE(sourcePath);
    FREE(metaDir);
    return ec;
}

ERROR_CODE DeformBarrierInfo(const char *barrierInfoStr, BarrierInfo *curBarrierInfo)
{
    uint32      hi = 0;
    uint32      lo = 0;
    ERROR_CODE  ec = EC_SUCCESS;

    LOGINFO("Prepare deforming barrier info %s", barrierInfoStr);

    std::string barrierInfoString = std::string(barrierInfoStr);
    int count = std::count(barrierInfoString.begin(), barrierInfoString.end(), POUND_CHAR);

    if (count == COUNT_0) {
        /* based on lock barrier. */
        if (sscanf_s((char *)barrierInfoStr, "%8X/%8X", &hi, &lo) != SCANF_NUM_IN_LOCK_MODE) {
            goto ERROR;
        }
    } else if (count == COUNT_1) {
        /* based on csn barrier. */
        if (sscanf_s((char *)barrierInfoStr, "%8X/%8X#%lu", &hi, &lo,
                &(curBarrierInfo->barrierCSN)) != SCANF_NUM_IN_CSN_MODE) {
            goto ERROR;
        }
    } else {
        /* the based csn barrier format in xlog is "%08X/%08X#%lu#%lu",  it include lsn, csn and oldestxmin. */
        if (sscanf_s((char *)barrierInfoStr, "%8X/%8X#%lu#%lu", &hi, &lo, &(curBarrierInfo->barrierCSN),
                &(curBarrierInfo->oldestXmin)) != SCANF_NUM_IN_OTHER_MODE) {
            goto ERROR;
        }
    }

    curBarrierInfo->barrierLSN = ((uint64)hi) << 32 | lo;

    return ec;

ERROR:
    LOGERROR("Deform barrier info %s failed", barrierInfoStr);

    return EC_FILE_OPEN_FAILED;
}

ERROR_CODE issueCreateBarrierGsExecute(GSCONN *conn, char **barrierGaussTime, char *barrierQuery)
{
    ERROR_CODE  ulRet = EC_SUCCESS;
    char        createBarrierStmt[MAXPGPATH];
    char        *minCnName = NULL;
    char        *curNodeName = NULL;
    int         ret = 0;

    for (int i = 0; issueSQL[i] != NULL; i++) {
        if (clioptions.readOnlyStandbyCluster && i == BS_SET_STMT_TIMEOUT) {
            /* skip set statement_timeout when create barrier on read-only roach */
            continue;
        }
        ulRet = GsExecuteWithRetry(conn, issueSQL[i]);
        LOGDEBUG("execute %s during create barrier", issueSQL[i]);
        if (ulRet != EC_SUCCESS) {
            goto EXIT;
        }
        switch ((BarrierStep)i) {
           case BS_FETCH_MIN_CN:
               minCnName = STRDUP(PQgetvalue(conn->result, 0, 0));
               break;
            case BS_FETCH_CUR_CN:
               curNodeName = STRDUP(PQgetvalue(conn->result, 0, 0));
               break;
            case BS_FETCH_CUR_TIME:
               *barrierGaussTime = STRDUP(PQgetvalue(conn->result, 0, 0));
               break;
            default:
               break;
        }
        GsCloseStmt(conn);
    }

    if (strcmp(curNodeName, minCnName) != 0) {
        ret = snprintf_s(createBarrierStmt, MAXPGPATH, MAXPGPATH - 1,
                    "EXECUTE DIRECT ON(%s) $$ %s $$;", minCnName, barrierQuery);
    } else {
        ret = snprintf_s(createBarrierStmt, MAXPGPATH, MAXPGPATH - 1,
                    "%s;", barrierQuery);
    }
    securec_check_ss_c(ret, "", "");

    LOGINFO("before create barrier time is: %s.", *barrierGaussTime);

    /* Increase retry count for busy business case */
    ulRet = GsExecuteWithRetry(conn, createBarrierStmt);
    if (ulRet != EC_SUCCESS) {
        FREE(*barrierGaussTime);
    }

EXIT:
    FREE(minCnName);
    FREE(curNodeName);

    GsCloseStmt(conn);
    LOGINFO("after create barrier.");

    return ulRet;
}

/* *
 * issueCreateBarrier
 * Execute create barrier.
 *
 * @param bkpkey
 * @param dbPort
 * @param is_local_coordinator
 * @return
 */
ERROR_CODE issueCreateBarrier(char *bkpkey, uint32_t dbPort, bool is_local_coordinator, char **barrierGaussTime)
{
    bool bPassLessConn = true;
    GSCONN *conn = NULL;
    ERROR_CODE ulRet = EC_SUCCESS;
    char barrierQuery[MAXPGPATH] = {0};
    char *actualBkpKey = NULL;
    int nRet = 0;

    if (isResumeBkp() && clioptions.bIsPitrMode) {
        LOGINFO("Skip CreateBarrier in Pitr Xlog Backup ");
        return EC_SUCCESS;
    }

    actualBkpKey = basename(bkpkey);
    if (actualBkpKey == NULL) {
        return EC_BACKUP_NOT_VALID;
    }

    /* Call to getConsistencycallback for SFT testing */
#ifdef ROACH_SFT
    getConsistencycallback();
#endif

    nRet = snprintf_s(barrierQuery, sizeof(barrierQuery), sizeof(barrierQuery) - 1,
        "create barrier '%s_%s'", GetRoachTaskSlotName(clioptions.taskType), actualBkpKey);
    securec_check_ss_c(nRet, "", "");

    bPassLessConn = (clioptions.cmdlinePassword) ? false : true;

    /* Initialize gauss connection */
    ulRet = InitGaussConn(&conn, is_local_coordinator, agentGlobals->hostname,
        clioptions.userName, clioptions.dbName, dbPort, bPassLessConn);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    /* Create gauss connection */
    ulRet = GsConnectWithRetry(conn, clioptions.cmdlinePassword);
    if (ulRet != EC_SUCCESS) {
        DestroyGaussConn(&conn);
        return ulRet;
    }

    /* Set client min messages */
    ulRet = issueCreateBarrierGsExecute(conn, barrierGaussTime, barrierQuery);
    DestroyGaussConn(&conn);
    return ulRet;
}

/* *
 * DoCreateBarrier
 * Execute create barrier and generate barrier time.
 *
 * @param bkpkey
 * @param dbPort
 * @param is_local_coordinator
 * @return
 */
ERROR_CODE DoCreateBarrier(char *bkpkey, uint32_t dbPort, bool is_local_coordinator)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    char *barrierTime = NULL;

    ulRet = issueCreateBarrier(bkpkey, dbPort, is_local_coordinator, &barrierTime);
    if (EC_SUCCESS != ulRet) {
        LOGERROR("Error during create barrier");
        return ulRet;
    }

    ulRet = updateBarrierTimeBackupsIni(barrierTime);
    if (EC_SUCCESS != ulRet) {
        LOGERROR("Error during generation of Barrier time");
        goto END;
    }

    ulRet = SavesnapShotInfoForMetaRevert(bkpkey);
    if (ulRet != EC_SUCCESS) {
        goto END;
    }

    ulRet = PublishTableSstBackupSnapshot(bkpkey);
    if (ulRet != EC_SUCCESS) {
        goto END;
    }

END:
    FREE(barrierTime);
    return ulRet;
}

ERROR_CODE SavesnapShotInfoForMetaRevert(char *bkpkey)
{
    if (!IS_META_REVERT()) {
        return EC_SUCCESS;
    }

    char *metaDir = NULL;
    ERROR_CODE ulRet = GetLocalMetalDir(&metaDir, basename(bkpkey));
    if (EC_SUCCESS != ulRet) {
        LOGERROR("Error during get local meta directory");
        return ulRet;
    }

    fineGrained::MetaSnapshot snapshot;
    ulRet = snapshot.SaveSnapshotInfo(metaDir);
    if (ulRet != EC_SUCCESS) {
        LOGERROR("Error during save snapshot info");
        FREE(metaDir);
        return ulRet;
    }

    FREE(metaDir);
    return ulRet;
}

/* *
 * IssueStartArchive
 * Execute start archive mode
 *
 * @return
 */
ERROR_CODE IssueStartArchive()
{
    ERROR_CODE ec = EC_SUCCESS;
    return ec;
}

/* Copy barrier/lsn/tli from shared memory instDnInfo[shmemIdx] to nodeMetadata->datanodes[dnIdx].
 * dnIdx: instance index into nodeMetadata->datanodes[].
 * shmemIdx: virtual instance index into instDnInfo[] (0 ~ datanodeCount*parallelPerInstance-1). */
void updateDNChildProcAgentGlobals(int dnIdx, int shmemIdx)
{
    agentGlobals->nodeMetadata->datanodes[dnIdx].barrierLsn = agentGlobals->destShMeta->instDnInfo[shmemIdx].barrierLsn;
    agentGlobals->nodeMetadata->datanodes[dnIdx].barrierCSN = agentGlobals->destShMeta->instDnInfo[shmemIdx].barrierCSN;
    agentGlobals->nodeMetadata->datanodes[dnIdx].oldestXmin = agentGlobals->destShMeta->instDnInfo[shmemIdx].barrierOldestxmin;
    /* startLsn/stopLsn/tli must be read from shared memory (not nodeMetadata) because nodeMetadata
     * is heap memory (MALLOC) and fork COW prevents child processes from seeing modifications
     * made after fork (e.g. issueStartBackup sets startLsn, PresetupXlogFiles sets stopLsn/tli). */
    agentGlobals->nodeMetadata->datanodes[dnIdx].startLsn = agentGlobals->destShMeta->instDnInfo[shmemIdx].startLsn;
    agentGlobals->nodeMetadata->datanodes[dnIdx].stopLsn = agentGlobals->destShMeta->instDnInfo[shmemIdx].stopLsn;
    agentGlobals->nodeMetadata->datanodes[dnIdx].tli = agentGlobals->destShMeta->instDnInfo[shmemIdx].tli;
}

/* Copy barrier/lsn/tli from shared memory instCnInfo[shmemIdx] to nodeMetadata->coord[cnIdx].
 * cnIdx: instance index into nodeMetadata->coord[].
 * shmemIdx: virtual instance index into instCnInfo[] (0 ~ coordCount*parallelPerInstance-1). */
void updateCNChildProcAgentGlobals(int cnIdx, int shmemIdx)
{
    agentGlobals->nodeMetadata->coord[cnIdx].barrierLsn = agentGlobals->destShMeta->instCnInfo[shmemIdx].barrierLsn;
    agentGlobals->nodeMetadata->coord[cnIdx].barrierCSN = agentGlobals->destShMeta->instCnInfo[shmemIdx].barrierCSN;
    agentGlobals->nodeMetadata->coord[cnIdx].oldestXmin = agentGlobals->destShMeta->instCnInfo[shmemIdx].barrierOldestxmin;
    agentGlobals->nodeMetadata->coord[cnIdx].startLsn = agentGlobals->destShMeta->instCnInfo[shmemIdx].startLsn;
    agentGlobals->nodeMetadata->coord[cnIdx].stopLsn = agentGlobals->destShMeta->instCnInfo[shmemIdx].stopLsn;
    agentGlobals->nodeMetadata->coord[cnIdx].tli = agentGlobals->destShMeta->instCnInfo[shmemIdx].tli;
}
