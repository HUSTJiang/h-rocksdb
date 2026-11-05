/*
 * fine_meta_revert_restore.cpp
 * Zero-copy (meta-revert) restore: OBS file exchange + relfilenode map collection
 * and KV data migration from backup rocksdb to main rocksdb via CN-dispatched
 * system functions.
 */
#include "fine_tablemap_manager.h"
#include "fine_restore_manager.h"
#include "session.h"
#include "roach_master.h"
#include "roach_process.h"
#include "storage_manager.h"
#include "restore/restore_main.h"
#include "restore/asymmetric_restore.h"
#include "fine_agent.h"
#include "fine_meta_revert.h"
#include "gauss_libpq.h"
#include "thread_util.h"
#include "roach_common.h"
#include "roach_process_dfs.h"
#include <string>
#include <future>
#include <set>
#include <vector>
#include <dirent.h>
#include <unistd.h>
#include <sys/stat.h>

namespace fineGrained {

    /* ========================================================================
     * Part 1: Zero-copy file exchange + relfilenode map collection
     * (moved from fine_restore_online.cpp)
     * ======================================================================== */

    bool RestoreManager::ShouldSkipBucket(const std::string &objectName, const std::string &basePath,
        uint32_t nodeTotalCount, uint32_t nodeBucketMapFirstVal, std::string &lastDir)
    {
        /* Skip directory entries and invalid names */
        if (objectName.empty() || objectName.back() == '/' || objectName == basePath) {
            return true;
        }

        /* Parse bucket directory path */
        size_t lastSlashPos = objectName.rfind('/');
        size_t secondLastSlashPos = objectName.rfind('/', lastSlashPos - 1);

        lastDir = objectName.substr(0, lastSlashPos + 1);
        lastDir = lastDir.substr(secondLastSlashPos);

        /* Extract bucketId and check if it belongs to this node */
        std::string bucketIdStr = lastDir.substr(1, lastDir.length() - 1);
        uint32_t bucketId = (uint32_t)strtoul(bucketIdStr.c_str(), NULL, 10);
        LOGINFO("lastDir: %s, bucketId: %u, nodeTotalCount: %u, nodeBucketMapFirstVal: %u",
            lastDir.c_str(), bucketId, nodeTotalCount, nodeBucketMapFirstVal);

        return (bucketId % nodeTotalCount != nodeBucketMapFirstVal);
    }

    ERROR_CODE RestoreManager::ReplaceObsFileForMetaRevert(const RestoreInstInfo *instInfo,
        RelatedRelationInfo *newRelatedInfo, RelatedRelationInfo *oldRelatedInfo, bool useCopy)
    {
        if (!IsSupportFineCuObsTableSpace(GetObsTablespaceMode())) {
            LOGINFO("[REPLACE LSM] OBS tablespace not supported, skipping file replacement.");
            return EC_SUCCESS;
        }

        /* obsBackupPathStr = /obs_bucket/cu_obs_tbs */
        std::string obsBackupPathStr = GetObsStorePath(CU_OBS_TBS);
        /* srcBucketStr = obs_bucket */
        std::string srcBucketStr = GetBucketNameFromObsPath(obsBackupPathStr);
        /* basePath = cu_obs_tbs */
        std::string basePath = obsBackupPathStr.substr(srcBucketStr.length() + 2);

         /* oldRelativePath = tablespace_secondary/17356/2147500031 from map (query by pg_class reloptions) */
        std::string oldRelativePath = GetRelationPathFromOriginObsPath(oldRelatedInfo->obsStorePath);
        /* srcPath = cu_obs_tbs/tablespace_secondary/17356/2147500031 */
        std::string srcPath = basePath + "/" + oldRelativePath;

        std::string newRelativePath = GetRelationPathFromOriginObsPath(newRelatedInfo->obsStorePath);
        std::string dstPath = basePath + "/" + newRelativePath;

        LOGDEBUG("[REPLACE LSM] srcPath=%s, dstPath=%s", srcPath.c_str(), dstPath.c_str());

        return CopyOrRenameObsObjects(srcBucketStr, srcPath, dstPath, instInfo, useCopy);
    }

    ERROR_CODE RestoreManager::CopyOrRenameObsObjects(const std::string &srcBucketStr,
        const std::string &srcPath, const std::string &dstPath,
        const RestoreInstInfo *instInfo, bool useCopy)
    {
        ERROR_CODE ec = EC_SUCCESS;

        /* List files from src path and copy/rename to dst path */
        /* like obs://obs_backet/cu_obs_tbs/tablespace_secondary/17366/2147489278/0/26843545600002.0 */
        parray *objectList = agentGlobals->smgr->ListFiles(srcBucketStr.c_str(), srcPath.c_str(), NULL);
        if (objectList == NULL) {
            LOGERROR("ListFiles returned NULL for srcPath=%s", srcPath.c_str());
            return EC_SMGR_FAILED;
        }

        std::vector<RenameRecord> renamedFiles;

        for (size_t idx = 0; idx < parrayNum(objectList); idx++) {
            ObjectInfo *colObject = (ObjectInfo *)parrayGet(objectList, idx);
            if (colObject == NULL) {
                continue;
            }
            std::string objectName = colObject->objectName;
            std::string lastDir;

            if (ShouldSkipBucket(objectName, srcPath, instInfo->nodeTotalCount, instInfo->nodeBucketMapFirstVal, lastDir)) {
                continue;
            }

            size_t lastSlashPos = objectName.rfind('/');
            std::string suffixPath = objectName.substr(lastSlashPos + 1);

            /* cu_obs_tbs/tablespace_secondary/17356/2147500031 + /0/ + 26843545600002.0*/
            std::string dstFilePath = dstPath + lastDir + suffixPath;
            LOGINFO("[REPLACE LSM] %s obs cu files from %s to %s.", useCopy ? "Copy" : "Rename", objectName.c_str(), dstFilePath.c_str());

            /* Create dst directory if needed */
            std::string dstDirPath = "/" + srcBucketStr + "/" + dstPath + lastDir;
            if (!agentGlobals->smgr->PutObject(dstDirPath)) {
                LOGERROR("Put obs cu files to %s failed.", dstDirPath.c_str());
                ec = EC_SMGR_FAILED;
                break;
            }

            bool ok = CopyOrRenameOneObject(srcBucketStr, objectName, dstFilePath,
                colObject->objSize, useCopy, renamedFiles);
            if (!ok) {
                ec = EC_SMGR_FAILED;
                break;
            }
        }
        parrayWalk(objectList, ObjectInfoFree);
        parrayFree(objectList);

        return ec;
    }

    bool RestoreManager::CopyOrRenameOneObject(const std::string &srcBucketStr,
        const std::string &objectName, const std::string &dstFilePath,
        uint64_t objSize, bool useCopy, std::vector<RenameRecord> &renamedFiles)
    {
        bool ok = false;
        if (useCopy) {
            ok = agentGlobals->smgr->CopyObject(srcBucketStr.c_str(), objectName.c_str(),
                srcBucketStr.c_str(), dstFilePath.c_str(), objSize);
        } else {
            ok = agentGlobals->smgr->RenameObject(srcBucketStr.c_str(), objectName.c_str(), dstFilePath.c_str());
            if (ok) {
                renamedFiles.push_back({objectName, dstFilePath});
            }
        }

        if (!ok) {
            LOGERROR("[REPLACE LSM] %s obs cu files failed, from %s to %s.",
                useCopy ? "Copy" : "Rename", objectName.c_str(), dstFilePath.c_str());
            if (!useCopy && !renamedFiles.empty()) {
                LOGWARNING("[REPLACE LSM] Rollback %zu renamed files due to failure.", renamedFiles.size());
                for (auto it = renamedFiles.rbegin(); it != renamedFiles.rend(); ++it) {
                    bool rbOk = agentGlobals->smgr->RenameObject(srcBucketStr.c_str(),
                        it->dstObject.c_str(), it->srcObject.c_str());
                    if (!rbOk) {
                        LOGERROR("[REPLACE LSM] Rollback failed: %s -> %s",
                            it->dstObject.c_str(), it->srcObject.c_str());
                    }
                }
            }
        }

        return ok;
    }

    /*
     * ReplaceLsmTableFiles
     * Zero-copy (meta-revert) variant of ReplaceOneTableFiles.
     * - Main table types (REL_COL_TABLE / REL_COL_PART): swap files between old and new relations on OBS.
     * - cudesc / delta auxiliary types: do NOT exchange files; record old/new relfilenode into m_metaRevertMap
     * - Other relation types: skip.
     */
    ERROR_CODE RestoreManager::ReplaceLsmTableFiles(const RestoreInstInfo *instInfo, TableFileExchanger *exchanger,
        TableMapInfo *newTableInfo, TableMapInfo *oldTableInfo)
    {
        ERROR_CODE ec = EC_SUCCESS;
        RelatedRelationInfo *newRelatedInfo = exchanger->newRelInfo;
        uint32_t reltype = newRelatedInfo->reltype;

        LOGINFO("[REPLACE LSM] Processing relation type %u for table %s, oldRel=%u, newRel=%u",
            reltype, oldTableInfo->tblName, exchanger->oldRelInfo->relfileNode, newRelatedInfo->relfileNode);

        switch (reltype) {
            case REL_COL_TABLE:
            case REL_COL_PART: {
                /* main table: swap files between old and new relations on OBS */
                ec = ReplaceLsmMainTableFiles(instInfo, exchanger, newTableInfo, oldTableInfo);
                if (ec != EC_SUCCESS) {
                    LOGINFO("[REPLACE LSM] Failed to replace LSM main table files for type %u, ec=%d", reltype, ec);
                }
                break;
            }
            case REL_COL_CUDSEC:
            case REL_COL_PART_CUDESC: {
                AppendMetaRevertCudescMap(newTableInfo, exchanger);
                LOGDEBUG("[REPLACE LSM] Skip cudesc file exchange, recorded relfilenode map, type=%u", reltype);
                break;
            }
            case REL_COL_DELTA:
            case REL_COL_PART_DELTA: {
                AppendMetaRevertDeltaMap(newTableInfo, exchanger);
                LOGDEBUG("[REPLACE LSM] Skip delta file exchange, recorded relfilenode map, type=%u", reltype);
                break;
            }
            default:
                /* skip other relation types in zero-copy scenario */
                LOGDEBUG("[REPLACE LSM] Skip relation type %u in zero-copy restore", reltype);
                break;
        }

        return ec;
    }

    /*
     * ReplaceLsmMainTableFiles
     * Swap OBS CU files between old and new relations for the LSM main table.
     * If the original table still exists in the current cluster, use OBS copy
     * (preserves the original table's CU file references); otherwise use OBS
     * rename (more efficient, nothing references the old path).
     */
    ERROR_CODE RestoreManager::ReplaceLsmMainTableFiles(const RestoreInstInfo *instInfo,
        TableFileExchanger *exchanger, TableMapInfo *newTableInfo, TableMapInfo *oldTableInfo)
    {
        ERROR_CODE ec = EC_SUCCESS;
        RelatedRelationInfo *newRelatedInfo = exchanger->newRelInfo;
        RelatedRelationInfo *oldRelatedInfo = exchanger->oldRelInfo;

        if (newRelatedInfo->obsStorePath == NULL && oldRelatedInfo->obsStorePath == NULL) {
            LOGINFO("[REPLACE LSM] No OBS path for both relations, skip main table file replacement.");
            return EC_SUCCESS;
        }
        if (newRelatedInfo->obsStorePath == NULL || oldRelatedInfo->obsStorePath == NULL) {
            LOGERROR("[REPLACE LSM] Invalid OBS path, old=%s, new=%s",
                oldRelatedInfo->obsStorePath ? oldRelatedInfo->obsStorePath : "NULL",
                newRelatedInfo->obsStorePath ? newRelatedInfo->obsStorePath : "NULL");
            return EC_INVALID_ARGUMENT;
        }

        /* Check if the original table still exists in the current cluster. */
        bool origTableExists = true;
        if (exchanger->isChecked) {
            origTableExists = exchanger->isOriginTableExist;
        } else {
            ec = CheckOrigTableExist(instInfo, newTableInfo, oldTableInfo, &origTableExists);
            if (ec != EC_SUCCESS) {
                return ec;
            }
            exchanger->isChecked = true;
            exchanger->isOriginTableExist = origTableExists;
        }

        LOGINFO("[REPLACE LSM] %s main table CU files, oldRel[%s], newRel[%s], type=%u, origTableExists=%d",
            origTableExists ? "Copy" : "Rename",
            oldRelatedInfo->relationName, newRelatedInfo->relationName,
            newRelatedInfo->reltype, (int)origTableExists);

        ec= ReplaceObsFileForMetaRevert(instInfo, newRelatedInfo, oldRelatedInfo, origTableExists);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        if (!origTableExists) {
            WriteRenameMappingForTable(newRelatedInfo, oldRelatedInfo, oldTableInfo->schemaName, oldTableInfo->tblName);
        }

        return EC_SUCCESS;
    }

    void RestoreManager::WriteRenameMappingForTable(RelatedRelationInfo *newRelatedInfo,
        RelatedRelationInfo *oldRelatedInfo, const char *schemaName, const char *tableName)
    {
        const char *obsPath = GetObsStorePath(CU_OBS_TBS);
        if (obsPath == NULL) {
            LOGINFO("[REPLACE LSM] OBS tablespace not configured, skip writing rename mapping.");
            return;
        }

        if (!m_renameMapOwned) {
            std::string mapFilePath;
            ERROR_CODE pathEc = BuildRenameMapFilePath(mapFilePath, schemaName, tableName);
            if (pathEc == EC_SUCCESS && access(mapFilePath.c_str(), F_OK) == 0) {
                LOGINFO("[RENAME MAP] File for %s.%s already exists (created by another DN), skip.",
                    schemaName, tableName);
                return;
            }
        }

        std::string obsBackupPathStr(obsPath);
        std::string bucket = GetBucketNameFromObsPath(obsBackupPathStr);
        std::string basePath = obsBackupPathStr.substr(bucket.length() + 2);

        std::string oldRelativePath = GetRelationPathFromOriginObsPath(oldRelatedInfo->obsStorePath);
        std::string srcPath = basePath + "/" + oldRelativePath;
        size_t lastSlash = srcPath.rfind('/');
        std::string prefix = srcPath.substr(0, lastSlash);

        ERROR_CODE writeEc = WriteRenameMapping(bucket, prefix,
            oldRelatedInfo->relfileNode, newRelatedInfo->relfileNode,
            schemaName, tableName);
        if (writeEc == EC_SUCCESS) {
            m_renameMapOwned = true;
        } else {
            LOGWARNING("[REPLACE LSM] Failed to write rename mapping for %s.%s, "
                "rollback may not work for this table.",
                schemaName, tableName);
        }
    }

    ERROR_CODE RestoreManager::CheckOrigTableExist(const RestoreInstInfo *instInfo,
        TableMapInfo *newTableInfo, TableMapInfo *oldTableInfo, bool *exist)
    {
        if (newTableInfo != NULL && oldTableInfo != NULL &&
            strcmp(oldTableInfo->schemaName, newTableInfo->schemaName) == 0 &&
            strcmp(oldTableInfo->tblName, newTableInfo->tblName) == 0) {
            *exist = false;
            return EC_SUCCESS;
        }

        GSCONN *conn = instInfo->conn;
        ERROR_CODE ec = EC_SUCCESS;
        char query[MAX_QUERY_LEN] = {0};
        errno_t rc = 0;

        rc = snprintf_s(query, MAX_QUERY_LEN, MAX_QUERY_LEN - 1, FG_CHECK_TABLE_QUERY,
            oldTableInfo->tblName, oldTableInfo->schemaName);
        securec_check_ss_c(rc, "", "");

        ec = GsExecuteWithRetry(conn, query);
        if (ec != EC_SUCCESS) {
            LOGERROR("Check origTable Exist: query failed: %s", query);
            GsCloseStmt(conn);
            return ec;
        }

        int nrows = PQntuples(conn->result);
        *exist = (nrows > 0);

        GsCloseStmt(conn);
        return EC_SUCCESS;
    }

    void RestoreManager::AppendMetaRevertCudescMap(TableMapInfo *newTableInfo, TableFileExchanger *exchanger)
    {
        RelatedRelationInfo *newRelatedInfo = exchanger->newRelInfo;
        RelatedRelationInfo *oldRelatedInfo = exchanger->oldRelInfo;

        if (newTableInfo == NULL || newRelatedInfo == NULL || oldRelatedInfo == NULL) {
            return;
        }

        std::string tableName = std::string(newTableInfo->schemaName) + "." + std::string(newTableInfo->tblName);
        MetaRevertTableEntry &entry = m_metaRevertMap[tableName];
        entry.tableName = tableName;
        entry.isPartition = newTableInfo->isPartition;

        RelfilenodeMap relmap;
        relmap.oldCudescRel = oldRelatedInfo->relfileNode;
        relmap.newCudescRel = newRelatedInfo->relfileNode;
        relmap.oldDeltaRel = 0;
        relmap.newDeltaRel = 0;
        entry.relmap.push_back(relmap);

        LOGDEBUG("[REPLACE LSM] Recorded cudesc map for %s: oldRel=%u, newRel=%u, isPartition=%d",
            tableName.c_str(), oldRelatedInfo->relfileNode, newRelatedInfo->relfileNode,
            (int)newTableInfo->isPartition);
    }

    void RestoreManager::AppendMetaRevertDeltaMap(TableMapInfo *newTableInfo, TableFileExchanger *exchanger)
    {
        RelatedRelationInfo *newRelatedInfo = exchanger->newRelInfo;
        RelatedRelationInfo *oldRelatedInfo = exchanger->oldRelInfo;

        if (newTableInfo == NULL || newRelatedInfo == NULL || oldRelatedInfo == NULL) {
            return;
        }

        std::string tableName = std::string(newTableInfo->schemaName) + "." + std::string(newTableInfo->tblName);
        MetaRevertTableEntry &entry = m_metaRevertMap[tableName];
        entry.tableName = tableName;
        entry.isPartition = newTableInfo->isPartition;

        /* Find the matching cudesc entry (matching relfilenode) and fill delta fields;
         * fall back to pushing a fresh entry if the cudesc row was not recorded first. */
        bool updated = false;
        for (auto &relmap : entry.relmap) {
            if (relmap.oldDeltaRel == 0 && relmap.newDeltaRel == 0) {
                relmap.oldDeltaRel = oldRelatedInfo->relfileNode;
                relmap.newDeltaRel = newRelatedInfo->relfileNode;
                updated = true;
                break;
            }
        }
        if (!updated) {
            RelfilenodeMap relmap;
            relmap.oldCudescRel = 0;
            relmap.newCudescRel = 0;
            relmap.oldDeltaRel = oldRelatedInfo->relfileNode;
            relmap.newDeltaRel = newRelatedInfo->relfileNode;
            entry.relmap.push_back(relmap);
        }

        LOGDEBUG("[REPLACE LSM] Recorded delta map for %s: oldRel=%u, newRel=%u, isPartition=%d",
            tableName.c_str(), oldRelatedInfo->relfileNode, newRelatedInfo->relfileNode,
            (int)newTableInfo->isPartition);
    }

    /* ========================================================================
     * Part 2: KV data migration from backup rocksdb to main rocksdb
     * (moved from fine_restore_manager.cpp)
     * ======================================================================== */

    /*
     * Construct the per-schema SQL query: SELECT c.relname, pg.vgroup_id
     * joining pg_class, pg_namespace, pgxc_class, pgxc_group filtered by
     * schema name and the IN clause of table names from the restore list.
     */
    std::string RestoreManager::BuildVgroupMapQuery(const RestoreListEntry *schemaEntry)
    {
        /* Build IN clause of table names for this schema. */
        std::string inClause;
        for (uint32_t j = 0; j < schemaEntry->tblCnt; j++) {
            RestoreListCell *cell = (RestoreListCell *)parrayGet(schemaEntry->tables, j);
            if (j > 0) {
                inClause += ",";
            }
            inClause = inClause + "'" + cell->tableName + "'";
        }

        if (inClause.empty()) {
            return "";
        }

        std::string query =
            "SELECT c.relname, pg.vgroup_id FROM pg_class c "
            "JOIN pg_namespace n ON c.relnamespace = n.oid "
            "JOIN pgxc_class pc ON pc.pcrelid = c.oid "
            "JOIN pgxc_group pg ON pg.group_name = pc.pgroup "
            "WHERE n.nspname = '";
        query += schemaEntry->schemaName;
        query += "' AND c.relname IN (" + inClause + ")";
        return query;
    }

    ERROR_CODE RestoreManager::CreateMainConn(GSCONN **mainConn)
    {
        NODE_METADATA *meta = agentGlobals->nodeMetadata;

        uint32_t port = 0;
        if (masterGlobals->coordinatorPort != 0) {
            port = masterGlobals->coordinatorPort;
        } else if (meta->coordCount != 0 && meta->coord[0].port != 0) {
            port = meta->coord[0].port;
        } else {
            LOGERROR("Master has no coordinator available for meta-revert restore");
            return EC_UNKNOWN_INTERNAL_ERROR;
        }

        ERROR_CODE ec = CreateGaussConn(DEFAULT_DB_NAME, port, clioptions.userName,
                agentGlobals->hostname, NULL, mainConn);
        if (ec != EC_SUCCESS) {
            LOGERROR("Connect to CN(port %u) failed: %s", port, getErrmsg(ec));
            DestroyGaussConn(mainConn);
            return ec;
        }
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::GenerateVgroupTableMap(GSCONN *conn)
    {
        ERROR_CODE ec = EC_SUCCESS;

        /* Track which restore tables were found so we can warn about missing ones. */
        std::set<std::string> foundTables;
        for (size_t i = 0; i < parrayNum(m_newTableList); i++) {
            RestoreListEntry *schemaEntry = (RestoreListEntry *)parrayGet(m_newTableList, i);
            if (schemaEntry == NULL || schemaEntry->tables == NULL) {
                continue;
            }

            std::string query = BuildVgroupMapQuery(schemaEntry);
            if (query.empty()) {
                continue;
            }

            ec = GsExecuteWithRetry(conn, query.c_str());
            if (ec != EC_SUCCESS) {
                LOGERROR("Failed to query vgroup map for schema %s: %s", schemaEntry->schemaName, getErrmsg(ec));
                goto END;
            }

            uint32_t rowCnt = PQntuples(conn->result);
            if (rowCnt != schemaEntry->tblCnt) {
                LOGERROR("Get schema %s, table count is not same wite m_newTableList, expect: %u, actually: %u",
                    schemaEntry->schemaName, schemaEntry->tblCnt, rowCnt);
                goto END;
            }

            for (uint32_t r = 0; r < rowCnt; r++) {
                std::string fullName = std::string(schemaEntry->schemaName) + "." + PQgetvalue(conn->result, r, 0);
                const char *vgroupStr = PQgetvalue(conn->result, r, 1);
                uint64 vgroupId = strtoull(vgroupStr, NULL, 10);
                m_vgroupTableMap[vgroupId].push_back(fullName);
            }
            GsCloseStmt(conn);
        }

    END:
        GsCloseStmt(conn);
        return ec;
    }

    ERROR_CODE RestoreManager::LoadBarrierCsnFromSnapshotInfo()
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *localMetaDir = NULL;

        ec = GetLocalMetalDir(&localMetaDir, basename(globals->bkpKey));
        if (ec != EC_SUCCESS) {
            LOGERROR("LoadBarrierCsnFromSnapshotInfo: failed to get local meta dir: %s", getErrmsg(ec));
            return ec;
        }

        ec = MetaSnapshot::GetBarrierCsnFromSnapshotInfo(localMetaDir, m_barrierCsn);
        FREE(localMetaDir);
        if (ec != EC_SUCCESS) {
            LOGERROR("LoadBarrierCsnFromSnapshotInfo: failed to get barrier CSN from snapshot.info, ec=%d", ec);
            return ec;
        }

        LOGINFO("LoadBarrierCsnFromSnapshotInfo: barrier CSN = %lu", m_barrierCsn);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::StartRestoreKVStoreForVgroups(GSCONN *mainConn,
        std::set<uint64> &startedVgroups)
    {
        ERROR_CODE ec = EC_SUCCESS;
        for (auto &vgroupEntry : m_vgroupTableMap) {
            uint64 vgroupId = vgroupEntry.first;
            char startSql[MAX_FG_PATH_LEN] = {0};
            errno_t ret = snprintf_s(startSql, MAX_FG_PATH_LEN, MAX_FG_PATH_LEN - 1,
                "SELECT pgxc_restore_kvstore_start_up(%lu)", (unsigned long)vgroupId);
            securec_check_ss_c(ret, "", "");
            ERROR_CODE startEc = GsExecuteWithRetry(mainConn, startSql);
            if (startEc != EC_SUCCESS) {
                LOGERROR("pgxc_restore_kvstore_start_up(%lu) failed: %s", (unsigned long)vgroupId, getErrmsg(startEc));
                if (ec == EC_SUCCESS) {
                    ec = startEc;
                }
            } else {
                startedVgroups.insert(vgroupId);
            }
        }
        return ec;
    }

    ERROR_CODE RestoreManager::RestoreAllTablesKV(const std::set<uint64> &startedVgroups, bool &hasFailed)
    {
        ERROR_CODE ec = EC_SUCCESS;
        hasFailed = false;

        auto threadPool = ThreadUtil::GetInstance().getConnThreadPool();
        std::vector<std::future<ERROR_CODE>> futures;
        std::vector<std::string> tableNames;

        for (auto &vgroupEntry : m_vgroupTableMap) {
            uint64 vgroupId = vgroupEntry.first;
            if (startedVgroups.find(vgroupId) == startedVgroups.end()) {
                continue;
            }
            for (auto &tableName : vgroupEntry.second) {
                tableNames.push_back(tableName);
                futures.push_back(std::move(threadPool->submit(
                    [this, vgroupId, tableName]() {
                        return this->RestoreOneTableKV(vgroupId, tableName);
                    })));
            }
        }

        for (size_t i = 0; i < futures.size(); i++) {
            ERROR_CODE tableEc = futures[i].get();
            if (tableEc != EC_SUCCESS) {
                hasFailed = true;
                LOGERROR("RestoreOneTableKV failed for table %s, ec=%d", tableNames[i].c_str(), tableEc);
                if (ec == EC_SUCCESS) {
                    ec = tableEc;
                }
            }
        }

        return ec;
    }

    ERROR_CODE RestoreManager::PrepareMetaRevertRestoreDataContext(GSCONN *mainConn)
    {
        if (agentGlobals->preProcessMgr != NULL) {
            m_masterMetaRevertMap = agentGlobals->preProcessMgr->GetMasterMetaRevertMap();
        }

        ERROR_CODE ec = LoadBarrierCsnFromSnapshotInfo();
        if (ec != EC_SUCCESS) {
            return ec;
        }

        if (m_masterMetaRevertMap.empty()) {
            LOGINFO("m_masterMetaRevertMap is empty, nothing to migrate");
            return EC_SUCCESS;
        }

        ec = GenerateVgroupTableMap(mainConn);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to generate vgroup table map: %s", getErrmsg(ec));
            return ec;
        }

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::RestoreDataForMetaRevert()
    {
        if (!IS_META_REVERT() || !clioptions.bMaster) {
            return EC_SUCCESS;
        }

        LOGINFO("Start to restore cudesc and delta data from rocksdb instance.");
        ERROR_CODE ec = EC_SUCCESS;

        GSCONN *mainConn = NULL;
        ec = CreateMainConn(&mainConn);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        ec = PrepareMetaRevertRestoreDataContext(mainConn);
        if (ec != EC_SUCCESS || m_masterMetaRevertMap.empty()) {
            GsCloseStmt(mainConn);
            DestroyGaussConn(&mainConn);
            return ec;
        }

        std::set<uint64> startedVgroups;
        for (const auto &entry : m_vgroupTableMap) {
            startedVgroups.insert(entry.first);
        }

        bool hasFailed = false;
        ERROR_CODE tableEc = RestoreAllTablesKV(startedVgroups, hasFailed);
        if (ec == EC_SUCCESS) {
            ec = tableEc;
        }

        GsCloseStmt(mainConn);
        DestroyGaussConn(&mainConn);

        if (!hasFailed && ec == EC_SUCCESS) {
            LOGINFO("Successfully restore cudesc and delta data from rocksdb instance.");
        }
        return ec;
    }

    /*
     * RestoreOneTableKV
     * Migrate cudesc and delta KV entries for one table.
     * Creates an independent CN connection; runs on thread pool worker.
     */
    ERROR_CODE RestoreManager::RestoreOneTableKV(uint64 vgroupId, const std::string &tableName)
    {
        ERROR_CODE ec = EC_SUCCESS;
        auto it = m_masterMetaRevertMap.find(tableName);
        if (it == m_masterMetaRevertMap.end()) {
            LOGINFO("Restore OneTableKV: table %s not in master map, skip", tableName.c_str());
            return EC_SUCCESS;
        }
        LOGINFO("Restore OneTableKV: table %s found in master map, relmap count=%zu",
            tableName.c_str(), it->second.relmap.size());

        GSCONN *conn = NULL;
        ec = CreateMainConn(&conn);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        const MetaRevertTableEntry &entry = it->second;
        for (auto &relmap : entry.relmap) {
            ec = RestoreOneRelmapKV(conn, vgroupId, relmap);
            if (ec != EC_SUCCESS) {
                LOGERROR("RestoreOneTableKV: KV migration failed for table %s, ec=%d", tableName.c_str(), ec);
                GsCloseStmt(conn);
                DestroyGaussConn(&conn);
                return ec;
            }
        }

        GsCloseStmt(conn);
        DestroyGaussConn(&conn);
        return EC_SUCCESS;
    }

    /*
     * Helper: migrate KV entries for one cudesc/delta relfilenode pair.
     * relType 3 = cudesc, relType 2 = delta (per T9 spec).
     */
    ERROR_CODE RestoreManager::RestoreOneRelmapKV(GSCONN *conn, uint64 vgroupId,
        const RelfilenodeMap &relmap)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char sql[MAX_FG_PATH_LEN] = {0};
        errno_t ret = EOK;

        LOGDEBUG("Restore rel kv: vgroup=%lu, oldCudescRel=%u, newCudescRel=%u, oldDeltaRel=%u, newDeltaRel=%u, barrierCsn=%lu",
            (unsigned long)vgroupId, relmap.oldCudescRel, relmap.newCudescRel,
            relmap.oldDeltaRel, relmap.newDeltaRel, (unsigned long)m_barrierCsn);
        if (relmap.oldCudescRel != 0 && relmap.newCudescRel != 0) {
            ret = snprintf_s(sql, MAX_FG_PATH_LEN, MAX_FG_PATH_LEN - 1,
                "SELECT pgxc_restore_kv_from_backup(%lu, %u, %u, %lu, 3)",
                (unsigned long)vgroupId, relmap.oldCudescRel, relmap.newCudescRel, (unsigned long)m_barrierCsn);
            securec_check_ss_c(ret, "", "");
            ec = GsExecuteWithRetry(conn, sql);
            if (ec != EC_SUCCESS) {
                LOGERROR("Restore rel kv: cudesc migration (oldCudescRel=%u, newCudescRel=%u) failed: %s",
                    relmap.oldCudescRel, relmap.newCudescRel, getErrmsg(ec));
                return ec;
            }
        }

        if (relmap.oldDeltaRel != 0 && relmap.newDeltaRel != 0) {
            ret = snprintf_s(sql, MAX_FG_PATH_LEN, MAX_FG_PATH_LEN - 1,
                "SELECT pgxc_restore_kv_from_backup(%lu, %u, %u, %lu, 2)",
                (unsigned long)vgroupId, relmap.oldDeltaRel, relmap.newDeltaRel, (unsigned long)m_barrierCsn);
            securec_check_ss_c(ret, "", "");
            ec = GsExecuteWithRetry(conn, sql);
            if (ec != EC_SUCCESS) {
                LOGERROR("Restore rel kv: delta migration (oldDeltaRel=%u, newDeltaRel=%u) failed: %s",
                    relmap.oldDeltaRel, relmap.newDeltaRel, getErrmsg(ec));
                return ec;
            }
        }

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::BuildRenameMapDirPath(std::string &mapDirPath)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *basePath = NULL;

        if (clioptions.mediaType == ROACH_MEDIA_TYPE_OBS) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, &basePath, CONCAT_FIVE_ARGS,
                clioptions.metaDataPath, clioptions.clusterUniqueID, ROACHMETADATAPATH,
                globals->bkpKey, "rename_map");
        } else {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, &basePath, CONCAT_FOUR_ARGS,
                clioptions.metaDataPath, ROACHMETADATAPATH, globals->bkpKey, "rename_map");
        }
        if (ec != EC_SUCCESS) {
            return ec;
        }
        mapDirPath = basePath;
        FREE(basePath);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::BuildRenameMapFilePath(std::string &mapFilePath,
        const char *schemaName, const char *tableName)
    {
        std::string mapDirPath;
        ERROR_CODE ec = BuildRenameMapDirPath(mapDirPath);
        if (ec != EC_SUCCESS) {
            return ec;
        }
        mapFilePath = mapDirPath + "/" + std::string(clioptions.dbName) + "." +
            std::string(schemaName) + "." + std::string(tableName);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::WriteRenameMapping(const std::string &bucket,
        const std::string &prefix, uint32_t oldRelfilenode, uint32_t newRelfilenode,
        const char *schemaName, const char *tableName)
    {
        std::string mapFilePath;
        ERROR_CODE ec = BuildRenameMapFilePath(mapFilePath, schemaName, tableName);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        std::string mapDir = mapFilePath.substr(0, mapFilePath.rfind('/'));
        if (access(mapDir.c_str(), F_OK) != 0) {
            if (mkdir(mapDir.c_str(), 0700) != 0 && errno != EEXIST) {
                LOGERROR("Failed to create rename_map dir %s, errno=%d", mapDir.c_str(), errno);
                return EC_FILE_OPEN_FAILED;
            }
        }

        FILE *fp = fopen(mapFilePath.c_str(), "a+");
        if (fp == NULL) {
            LOGERROR("Open rename_map file %s failed, errno=%d", mapFilePath.c_str(), errno);
            return EC_FILE_OPEN_FAILED;
        }

        fprintf(fp, "bucket=%s\n", bucket.c_str());
        fprintf(fp, "prefix=%s\n", prefix.c_str());
        fprintf(fp, "old_relfilenode=%u\n", oldRelfilenode);
        fprintf(fp, "new_relfilenode=%u\n", newRelfilenode);
        fclose(fp);

        LOGINFO("[RENAME MAP] Written mapping for %s.%s.%s: %u -> %u",
            clioptions.dbName, schemaName, tableName, oldRelfilenode, newRelfilenode);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::ParseRenameMapFile(const std::string &mapFilePath,
        std::vector<RenameMapEntry> &entries)
    {
        FILE *fp = fopen(mapFilePath.c_str(), "r");
        if (fp == NULL) {
            LOGERROR("[ROLLBACK] Cannot open rename_map file %s, errno=%d", mapFilePath.c_str(), errno);
            return EC_FILE_OPEN_FAILED;
        }

        char line[MAX_FG_PATH_LEN];
        RenameMapEntry current;
        bool hasEntry = false;
        while (fgets(line, sizeof(line), fp) != NULL) {
            size_t len = strlen(line);
            if (len > 0 && line[len - 1] == '\n') {
                line[len - 1] = '\0';
            }
            if (strncmp(line, "bucket=", 7) == 0) {
                if (hasEntry) {
                    entries.push_back(current);
                }
                current = RenameMapEntry();
                current.bucket = line + 7;
                hasEntry = true;
            } else if (strncmp(line, "prefix=", 7) == 0) {
                current.prefix = line + 7;
            } else if (strncmp(line, "old_relfilenode=", 16) == 0) {
                current.oldRelfilenode = line + 16;
            } else if (strncmp(line, "new_relfilenode=", 16) == 0) {
                current.newRelfilenode = line + 16;
            }
        }
        if (hasEntry) {
            entries.push_back(current);
        }
        fclose(fp);

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::RollbackTableRename(media::StorageManager *smgr,
        const std::string &mapFilePath, const std::string &tableFullName)
    {
        ERROR_CODE ec = EC_SUCCESS;

        std::vector<RenameMapEntry> entries;
        ec = ParseRenameMapFile(mapFilePath, entries);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        LOGINFO("[ROLLBACK] Table %s has %zu rename entries", tableFullName.c_str(), entries.size());

        for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
            std::string newListPath = it->prefix + "/" + it->newRelfilenode;
            std::string oldRelfilenodeStr = it->oldRelfilenode;
            std::string newRelfilenodeStr = it->newRelfilenode;

            parray *objectList = smgr->ListFiles(it->bucket.c_str(), newListPath.c_str(), NULL);
            if (objectList == NULL) {
                LOGERROR("[ROLLBACK] ListFiles returned NULL for %s", newListPath.c_str());
                continue;
            }

            for (size_t idx = 0; idx < parrayNum(objectList); idx++) {
                ObjectInfo *colObject = (ObjectInfo *)parrayGet(objectList, idx);
                if (colObject == NULL) {
                    continue;
                }

                std::string objectName = colObject->objectName;
                if (objectName.empty() || objectName.back() == '/') {
                    continue;
                }
                size_t pos = objectName.find(newRelfilenodeStr);
                if (pos == std::string::npos) {
                    continue;
                }

                size_t endPos = pos + newRelfilenodeStr.length();
                bool validMatch = (pos == 0 || objectName[pos - 1] == '/') && (endPos == objectName.length() || objectName[endPos] == '/');
                if (!validMatch) {
                    continue;
                }

                std::string dstObject = objectName;
                dstObject.replace(pos, newRelfilenodeStr.length(), oldRelfilenodeStr);

                LOGINFO("[ROLLBACK] Rename %s -> %s", objectName.c_str(), dstObject.c_str());
                if (!smgr->RenameObject(it->bucket.c_str(), objectName.c_str(), dstObject.c_str())) {
                    LOGERROR("[ROLLBACK] Rename failed: %s -> %s", objectName.c_str(), dstObject.c_str());
                }
            }
            parrayWalk(objectList, ObjectInfoFree);
            parrayFree(objectList);
        }

        if (unlink(mapFilePath.c_str()) != 0) {
            LOGWARNING("[ROLLBACK] Failed to delete rename_map file %s, errno=%d", mapFilePath.c_str(), errno);
        }

        return ec;
    }

    ERROR_CODE RestoreManager::LoadSuccessTableList(std::set<std::string> &successTables)
    {
        char *successListPath = NULL;
        ERROR_CODE ec = BuildResultOfInsertPath(&successListPath, true);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        FILE *fp = fopen(successListPath, "r");
        if (fp == NULL) {
            LOGWARNING("[ROLLBACK] successful_table_list.lst not found at %s, "
                       "will rollback ALL tables with rename mappings.", successListPath);
        } else {
            char line[MAX_FG_PATH_LEN];
            while (fgets(line, sizeof(line), fp) != NULL) {
                size_t len = strlen(line);
                if (len > 0 && line[len - 1] == '\n') {
                    line[len - 1] = '\0';
                }
                if (strlen(line) > 0) {
                    successTables.insert(std::string(line));
                }
            }
            fclose(fp);
            LOGINFO("[ROLLBACK] Read %zu tables from successful_table_list.lst", successTables.size());
        }
        FREE(successListPath);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::PerformRollbackRename(media::StorageManager *smgr)
    {
        ERROR_CODE ec = EC_SUCCESS;

        std::string mapDirPath;
        ec = BuildRenameMapDirPath(mapDirPath);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        std::set<std::string> successTables;
        ec = LoadSuccessTableList(successTables);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        DIR *dir = opendir(mapDirPath.c_str());
        if (dir == NULL) {
            LOGINFO("[ROLLBACK] rename_map directory %s does not exist, nothing to rollback.", mapDirPath.c_str());
            return EC_SUCCESS;
        }

        uint32_t rollbackCount = 0;
        uint32_t skipCount = 0;
        struct dirent *entry;
        while ((entry = readdir(dir)) != NULL) {
            if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                continue;
            }

            std::string tableFullName(entry->d_name);
            std::string mapFilePath = mapDirPath + "/" + tableFullName;

            if (successTables.find(tableFullName) != successTables.end()) {
                LOGINFO("[ROLLBACK] Table %s restored successfully, skip.", tableFullName.c_str());
                skipCount++;
                continue;
            }

            LOGINFO("[ROLLBACK] Table %s not in success list, performing reverse rename.", tableFullName.c_str());
            ERROR_CODE tblEc = RollbackTableRename(smgr, mapFilePath, tableFullName);
            if (tblEc != EC_SUCCESS) {
                LOGERROR("[ROLLBACK] Failed to rollback table %s", tableFullName.c_str());
            } else {
                rollbackCount++;
            }
        }
        closedir(dir);

        LOGINFO("[ROLLBACK] Summary: %u tables rolled back, %u tables skipped.", rollbackCount, skipCount);
        return EC_SUCCESS;
    }
}
