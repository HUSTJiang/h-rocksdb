/*
 * fine_meta_revert.cpp
 * MetaSnapshot implementation for zero-copy backup metadata management.
 */

#include "fine_meta_revert.h"
#include "roach_agent.h"
#include "gauss_libpq.h"
#include "json.h"
#include "roach_common.h"

namespace fineGrained {

/*
 * MetaSnapshot::QueryFromSubscription
 * Query pgxc_group_subscription for the backup_delay subscription record.
 * Condition: type='backup_delay_read'. Only one record expected (global barrier CSN).
 * Populates m_metaRevertInfo. Fail-fast if no record exists.
 */
ERROR_CODE MetaSnapshot::QueryFromSubscription()
{
    GSCONN *conn = NULL;
    ERROR_CODE ec = EC_SUCCESS;

    const char *query = "SELECT source, upto_csn, last_query_time::text, oldest_xmin "
                        "FROM pgxc_group_subscription "
                        "WHERE type = 'backup_delay_read' AND source = 0 AND target = 0";

    LOGINFO("Query backup_delay subscription from pgxc_group_subscription.");
    ec = CreateGaussConn(DEFAULT_DB_NAME, agentGlobals->coordPort,
                         clioptions.userName, agentGlobals->hostname, NULL, &conn);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to create gauss connection for MetaSnapshot query: %s", getErrmsg(ec));
        return ec;
    }

    ec = GsExecuteWithRetry(conn, query);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to query pgxc_group_subscription: %s", getErrmsg(ec));
        GsCloseStmt(conn);
        DestroyGaussConn(&conn);
        return ec;
    }

    int rowCnt = PQntuples(conn->result);
    if (rowCnt == 0) {
        LOGERROR("No backup_delay subscription record found in pgxc_group_subscription. "
                 "RequestSnapshotBarrier must be called first.");
        GsCloseStmt(conn);
        DestroyGaussConn(&conn);
        return EC_UNKNOWN_INTERNAL_ERROR;
    }

    /* Only one record expected: global barrier CSN */
    m_metaRevertInfo.vwOid = atooid(PQgetvalue(conn->result, 0, 0));
    m_metaRevertInfo.barrierCsn = atocsn(PQgetvalue(conn->result, 0, 1));
    m_metaRevertInfo.lastQueryTime = PQgetvalue(conn->result, 0, 2);
    m_metaRevertInfo.oldestXmin = atoxid(PQgetvalue(conn->result, 0, 3));

    LOGINFO("MetaSnapshot: vw_oid=%u, barrierCsn=%lu, last_query_time=%s, oldest_xmin=%lu",
            m_metaRevertInfo.vwOid, m_metaRevertInfo.barrierCsn,
            m_metaRevertInfo.lastQueryTime.c_str(), m_metaRevertInfo.oldestXmin);

    GsCloseStmt(conn);
    DestroyGaussConn(&conn);
    return EC_SUCCESS;
}

/*
 * MetaSnapshot::BuildSnapshotJson
 * Build JSON structure from m_metaRevertInfo and convert to string.
 * Output: jsonStr (caller must FREE), jsonStrLen.
 */
ERROR_CODE MetaSnapshot::BuildSnapshotJson(char **jsonStr, uint32_t *jsonStrLen)
{
    JSON_CTX *ctx = NULL;
    ERROR_CODE ec = EC_SUCCESS;

    ec = initJsonCtx(&ctx, JSON_CONTEXT_MEM);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to initialize JSON context for snapshot.info.");
        return ec;
    }

    JSON_OBJECT *rootObj = newJsonObject(ctx, 4);
    if (rootObj == NULL) {
        LOGERROR("Failed to create root JSON object for snapshot.info.");
        destroyJsonCtx(&ctx);
        return EC_MEMALLOC_FAILURE;
    }

    addKeyValueToObject(ctx, rootObj, "vw_oid",
                       newJsonValue(ctx, JSON_TYPE_UINTEGER, (void*)&m_metaRevertInfo.vwOid));
    addKeyValueToObject(ctx, rootObj, "barrierCsn",
                       newJsonValue(ctx, JSON_TYPE_UINTEGER64, (void*)&m_metaRevertInfo.barrierCsn));
    addKeyValueToObject(ctx, rootObj, "last_query_time",
                       newJsonStrValue(ctx, (char*)m_metaRevertInfo.lastQueryTime.c_str()));
    addKeyValueToObject(ctx, rootObj, "oldest_xmin",
                       newJsonValue(ctx, JSON_TYPE_UINTEGER64, (void*)&m_metaRevertInfo.oldestXmin));

    ec = jsonToString(rootObj, jsonStr, jsonStrLen);
    if (ec != EC_SUCCESS || *jsonStr == NULL) {
        LOGERROR("Failed to convert JSON to string for snapshot.info.");
        destroyJsonCtx(&ctx);
        return ec;
    }

    destroyJsonCtx(&ctx);
    return EC_SUCCESS;
}

/*
 * MetaSnapshot::SaveSnapshotInfo
 * Save snapshot info to ${metaDir}/snapshot.info as JSON format.
 * Fail-fast if write fails.
 */
ERROR_CODE MetaSnapshot::SaveSnapshotInfo(const char *metaDir)
{
    char *jsonStr = NULL;
    uint32_t jsonStrLen = 0;
    FILE *fp = NULL;
    char filePath[MAX_PATH_LEN] = {0};
    errno_t rc = 0;
    ERROR_CODE ec = EC_SUCCESS;

    /* If m_metaRevertInfo has not been populated yet, query it now. */
    if (m_metaRevertInfo.barrierCsn == 0) {
        ec = QueryFromSubscription();
        if (ec != EC_SUCCESS) {
            LOGERROR("SaveSnapshotInfo: failed to initialize m_metaRevertInfo from subscription.");
            return ec;
        }
    }

    rc = snprintf_s(filePath, MAX_PATH_LEN, MAX_PATH_LEN - 1, "%s/snapshot.info", metaDir);
    securec_check_ss_c(rc, "", "");

    ec = BuildSnapshotJson(&jsonStr, &jsonStrLen);
    if (ec != EC_SUCCESS) {
        return ec;
    }

    fp = fopen(filePath, "w");
    if (fp == NULL) {
        LOGERROR("Failed to open snapshot.info file %s: %s", filePath, gs_strerror(errno));
        FREE(jsonStr);
        return EC_FILE_OPEN_FAILED;
    }

    size_t written = fwrite(jsonStr, 1, jsonStrLen, fp);
    fclose(fp);
    FREE(jsonStr);

    if (written != jsonStrLen) {
        LOGERROR("Failed to write snapshot.info file %s: written=%zu, expected=%u",
                 filePath, written, jsonStrLen);
        return EC_FILE_WRITE_FAILED;
    }

    LOGINFO("Saved snapshot.info to %s.", filePath);
    return EC_SUCCESS;
}

/*
 * Read barrier CSN from ${metaDir}/snapshot.info file produced by SaveSnapshotInfo.
 */
static ERROR_CODE ReadSnapshotInfo(const char *metaDir, CommitSeqNo &barrierCsn,
    TransactionId *oldestXmin)
{
    ERROR_CODE ec = EC_SUCCESS;
    char filePath[MAX_PATH_LEN] = {0};
    errno_t rc = 0;
    char *fileContent = NULL;
    uint32_t fileLen = 0;
    JSON_CTX *ctx = NULL;
    JSON_OBJECT *rootObj = NULL;
    uint64_t csnValue = 0;
    uint64_t xminValue = 0;

    rc = snprintf_s(filePath, MAX_PATH_LEN, MAX_PATH_LEN - 1, "%s/snapshot.info", metaDir);
    securec_check_ss_c(rc, "", "");
    if (!FileExists(filePath)) {
        LOGERROR("snapshot.info not found at %s.", filePath);
        return EC_FILE_NOT_EXIST;
    }

    ec = readContentsAsStringFromFile(filePath, &fileContent, &fileLen);
    if (ec != EC_SUCCESS) {
        LOGERROR("failed to read %s: %s.", filePath, getErrmsg(ec));
        return ec;
    }

    ec = initJsonCtx(&ctx, JSON_CONTEXT_MEM);
    if (ec != EC_SUCCESS) {
        LOGERROR("initJsonCtx failed for %s.", filePath);
        FREE(fileContent);
        return ec;
    }

    ec = parseJsonString(ctx, fileContent, fileLen, &rootObj);
    if (ec != EC_SUCCESS || rootObj == NULL) {
        LOGERROR("parseJsonString failed for %s: %s.", filePath, getErrmsg(ec));
        if (ec == EC_SUCCESS) {
            /* parseJsonString returned success but produced no object; treat as format error. */
            ec = EC_JSON_INVALID_FORMAT;
        }
        destroyJsonCtx(&ctx);
        FREE(fileContent);
        return ec;
    }

    ec = getUint64ValueForKey(rootObj, "barrierCsn", &csnValue);
    if (ec != EC_SUCCESS) {
        LOGERROR("barrierCsn field missing or invalid in %s.", filePath);
        destroyJsonCtx(&ctx);
        FREE(fileContent);
        return ec;
    }

    if (oldestXmin != NULL) {
        ec = getUint64ValueForKey(rootObj, "oldest_xmin", &xminValue);
        if (ec != EC_SUCCESS || csnValue == 0 || xminValue == 0) {
            LOGERROR("backup snapshot CSN or xmin missing or invalid in %s.", filePath);
            destroyJsonCtx(&ctx);
            FREE(fileContent);
            return ec == EC_SUCCESS ? EC_JSON_INVALID_VALUE : ec;
        }
    }

    barrierCsn = static_cast<CommitSeqNo>(csnValue);
    if (oldestXmin != NULL) {
        *oldestXmin = static_cast<TransactionId>(xminValue);
    }
    destroyJsonCtx(&ctx);
    FREE(fileContent);

    LOGINFO("Get barrierCsn=%lu from %s.", barrierCsn, filePath);
    return EC_SUCCESS;
}

ERROR_CODE MetaSnapshot::GetBarrierCsnFromSnapshotInfo(const char *metaDir, CommitSeqNo &barrierCsn)
{
    return ReadSnapshotInfo(metaDir, barrierCsn, NULL);
}

ERROR_CODE MetaSnapshot::GetBackupViewFromSnapshotInfo(const char *metaDir,
    CommitSeqNo &barrierCsn, TransactionId &oldestXmin)
{
    return ReadSnapshotInfo(metaDir, barrierCsn, &oldestXmin);
}

} /* namespace fineGrained */
