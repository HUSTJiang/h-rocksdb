#include "fine_restore_manager.h"
#include "roach_process.h"
#include "roach_process_dfs.h"
#include "restore.h"
#include "restore/restore_main.h"
#include "restore/asymmetric_restore.h"
#include "fine_agent.h"
#include "restore/restore_cold_partition_table.h"
#include "gauss_libpq.h"

namespace fineGrained {
    STATIC ERROR_CODE RestoreOneBucketTableSsts(const char *kvstoreBaseDir,
        const char *bucketName, DATANODE_METADATA *dnMeta,
        const char *metadataPrefix, const char *metaBaseDir);
    ERROR_CODE RestoreManager::RestoreKVStoreBackupFiles(THREAD_CONTEXT *threadCtx)
    {
        LOGINFO("Zero-copy restore: download kvstore backup files from OBS.");
        ERROR_CODE ec = EC_SUCCESS;

        ec = RestoreKVStoreBackupFilesForProc(PARENT_PROC_SLOTID);
        if (ec != EC_SUCCESS) {
            LOGERROR("Restore rocksdb backup files encounter failure.");
            return ec;
        }

        setProcessState(PARENT_PROC_SLOTID, PROC_RESTORING_FILTERED_FILES_DONE);
        ec = waitForAllProcState(PROC_RESTORING_FILTERED_FILES_DONE, threadCtx);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        return ec;
    }

    ERROR_CODE RestoreManager::RestoreKVStoreBackupFilesForProc(int procSlotId)
    {
        ERROR_CODE ec = EC_SUCCESS;
        NODE_METADATA *meta = agentGlobals->nodeMetadata;
        uint32_t cuObsTbsOid = agentGlobals->cuObsTbsOid;

        /* OBS storage manager is required for downloading the tarball. */
        ec = fineGrained::InitAgentGlobalsSmgr();
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to init smgr for cvw restore, Error: %s", getErrmsg(ec));
            return ec;
        }

        ec = LoadBucketInfoFile();
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to load bucket info file for kvstore restore, Error: %s", getErrmsg(ec));
            return ec;
        }

        for (uint32_t count = 0; count < meta->datanodeCount; count++) {
            /* Multi-process: each process only restores DNs allotted to it. */
            int leadSlot = GetLeadSlotIdx(count);
            if (!isInstanceAllotedForMyProc(leadSlot, agentGlobals->destShMeta->instDnInfo,
                    agentGlobals->destShMeta->childProc[procSlotId])) {
                continue;
            }

            DATANODE_METADATA *dnMeta = &meta->datanodes[count];
            if (dnMeta == NULL || dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL ||
                dnMeta->localDataNBPath == NULL) {
                LOGINFO("Skip cvw restore for DN %u: incomplete metadata", count);
                continue;
            }

            ec = RestoreKVStoreBackupForOneDn(dnMeta, cuObsTbsOid);
            if (ec != EC_SUCCESS) {
                LOGERROR("Restore cvw backup files for DN %s failed, Error: %s", dnMeta->instanceName, getErrmsg(ec));
                return ec;
            }
        }

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::PrepareKVStoreRestoreContext(char **metadataPrefix, char **metaBaseDir,
        std::set<uint64_t> &bucketNameSet, DATANODE_METADATA *dnMeta)
    {
        ERROR_CODE ec = EC_SUCCESS;

        ec = GetMetadataPrefixPath(metadataPrefix);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to get metadata prefix path for DN %s", dnMeta->instanceName);
            return ec;
        }

        ec = GetLocalMetalDir(metaBaseDir, basename(globals->bkpKey));
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to get local metadata dir for DN %s", dnMeta->instanceName);
            FREE(*metadataPrefix);
            *metadataPrefix = NULL;
            return ec;
        }

        bucketNameSet = BuildKvstoreBucketIdSet(agentGlobals->bucketSplitInfo, dnMeta->instanceName);
        if (bucketNameSet.empty()) {
            LOGERROR("Failed to build kvstore bucket set for DN %s: empty result from bucketSplitInfo",
                dnMeta->instanceName);
            FREE(*metadataPrefix);
            FREE(*metaBaseDir);
            return EC_FG_METADATA_INVALID;
        }

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::RestoreAllBucketsCvwbackup(const char *kvstoreBaseDir,
        const std::set<uint64_t> &bucketNameSet, DATANODE_METADATA *dnMeta,
        const char *metadataPrefix, const char *metaBaseDir)
    {
        ERROR_CODE ec = EC_SUCCESS;
        for (uint64_t bucketName : bucketNameSet) {
            char bucketNameStr[32] = {0};
            errno_t ret = snprintf_s(bucketNameStr, sizeof(bucketNameStr), sizeof(bucketNameStr) - 1, "%lu", bucketName);
            securec_check_ss_c(ret, "", "");

            ec = RestoreOneBucketCvwbackup(kvstoreBaseDir, bucketNameStr,
                dnMeta, metadataPrefix, metaBaseDir);
            if (ec != EC_SUCCESS) {
                LOGERROR("Failed to restore cvw backup for DN %s bucket %s, Error: %s",
                    dnMeta->instanceName, bucketNameStr, getErrmsg(ec));
                return ec;
            }
        }
        return EC_SUCCESS;
    }

    STATIC ERROR_CODE RestoreOneBucketTableSsts(const char *kvstoreBaseDir,
        const char *bucketName, DATANODE_METADATA *dnMeta,
        const char *metadataPrefix, const char *metaBaseDir)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char restoreDir[MAXPGPATH] = {0};
        char *localDir = NULL;
        char *localTar = NULL;
        char *mediaTar = NULL;
        errno_t rc = snprintf_s(restoreDir, sizeof(restoreDir), sizeof(restoreDir) - 1,
            "%s/%s/%s/%s", kvstoreBaseDir, CVW_RESTORE_DIR, bucketName,
            TABLE_SST_RESTORE_DIR);
        securec_check_ss_c(rc, "", "");
        /* Never overlay a previous or partially extracted backup package. */
        ec = createDirIfNotEmpty(restoreDir);
        if (ec != EC_SUCCESS) return ec;
        ec = getConcatenatedPath(ROACH_LOG_ERROR, &localDir, CONCAT_THREE_ARGS,
            metaBaseDir, TABLE_SST_META_DIR, bucketName);
        if (ec != EC_SUCCESS) goto END;
        ec = createDirIfNotEmpty(localDir);
        if (ec != EC_SUCCESS) goto END;
        ec = getConcatenatedPath(ROACH_LOG_ERROR, &localTar, CONCAT_TWO_ARGS,
            localDir, TABLE_SST_META_TAR);
        if (ec != EC_SUCCESS) goto END;
        ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaTar, CONCAT_FOUR_ARGS,
            metadataPrefix, TABLE_SST_META_DIR, bucketName, TABLE_SST_META_TAR);
        if (ec != EC_SUCCESS) goto END;
        ec = fineGrained::ReadFileFromMedia(localTar, mediaTar);
        if (ec != EC_SUCCESS) goto END;
        ec = fineGrained::DeCompressFineMetaFile(localTar, restoreDir);
END:
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to download table SST package for DN %s bucket %s: %s",
                dnMeta->instanceName, bucketName, getErrmsg(ec));
        }
        if (localTar != NULL) removeFile(localTar);
        FREE(mediaTar);
        FREE(localTar);
        FREE(localDir);
        return ec;
    }

    static ERROR_CODE RestoreAllBucketsTableSsts(const char *kvstoreBaseDir,
        const std::set<uint64_t> &bucketNameSet, DATANODE_METADATA *dnMeta,
        const char *metadataPrefix, const char *metaBaseDir)
    {
        for (uint64_t bucket : bucketNameSet) {
            char bucketName[32] = {0};
            errno_t rc = snprintf_s(bucketName, sizeof(bucketName), sizeof(bucketName) - 1,
                "%lu", (unsigned long)bucket);
            securec_check_ss_c(rc, "", "");
            ERROR_CODE ec = RestoreOneBucketTableSsts(kvstoreBaseDir, bucketName,
                                                       dnMeta, metadataPrefix, metaBaseDir);
            if (ec != EC_SUCCESS) return ec;
        }
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::RestoreKVStoreBackupForOneDn(DATANODE_METADATA *dnMeta, uint32_t cuObsTbsOid)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *metadataPrefix = NULL;
        char *metaBaseDir = NULL;

        /* Construct kvstore base dir:
         * <localDataPath>/pg_tblspc/<cuObsTbsOid>/PG_9.2_201611171_<instName>/kvstore */
        char kvstoreBaseDir[MAXPGPATH] = {0};
        errno_t ret = snprintf_s(kvstoreBaseDir, MAXPGPATH, MAXPGPATH - 1, "%s/pg_tblspc/%u/%s_%s/%s",
            dnMeta->localDataPath, cuObsTbsOid, TABLESPACE_VERSION_DIRECTORY,
            dnMeta->instanceName, KV_STORE);
        securec_check_ss_c(ret, "", "");

        std::set<uint64_t> bucketNameSet;
        ec = PrepareKVStoreRestoreContext(&metadataPrefix, &metaBaseDir, bucketNameSet, dnMeta);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        LOGINFO("Restore kvstore backup for DN %s: bucketCount=%zu",
            dnMeta->instanceName, bucketNameSet.size());

        ec = RestoreAllBucketsTableSsts(kvstoreBaseDir, bucketNameSet,
            dnMeta, metadataPrefix, metaBaseDir);

        FREE(metadataPrefix);
        FREE(metaBaseDir);
        return ec;
    }

    /*
     * Prepare local restore dir, local tarball path, and media tarball path
     * for downloading and decompressing one bucket's cvwbackup.
     */
    STATIC ERROR_CODE PrepareCvwbackupPaths(const char *kvstoreBaseDir, const char *bucketName,
        const char *metaBaseDir, const char *metadataPrefix,
        char *localRestoreDir, char **localTarballPath, char **mediaTarballPath)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *localCompressDir = NULL;

        errno_t ret = snprintf_s(localRestoreDir, MAXPGPATH, MAXPGPATH - 1, "%s/%s/%s",
            kvstoreBaseDir, CVW_RESTORE_DIR, bucketName);
        securec_check_ss_c(ret, "", "");

        ec = createDirIfNotEmpty(localRestoreDir);
        if (ec != EC_SUCCESS && ec != EC_DIR_ALREADY_EXISTS && ec != EC_CONTENT_EXIST) {
            LOGERROR("Failed to create cvw restore dir %s, Error: %s", localRestoreDir, getErrmsg(ec));
            return ec;
        }

        ec = getConcatenatedPath(ROACH_LOG_ERROR, &localCompressDir, CONCAT_THREE_ARGS,
            metaBaseDir, ROCKSDB_META_DIR, bucketName);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        ec = createDirIfNotEmpty(localCompressDir);
        if (ec != EC_SUCCESS && ec != EC_DIR_ALREADY_EXISTS && ec != EC_CONTENT_EXIST) {
            LOGERROR("Failed to create compress dir %s, Error: %s", localCompressDir, getErrmsg(ec));
            FREE(localCompressDir);
            return ec;
        }
        ec = EC_SUCCESS;

        ec = getConcatenatedPath(ROACH_LOG_ERROR, localTarballPath, CONCAT_TWO_ARGS,
            localCompressDir, ROCKSDB_META_TAR);
        FREE(localCompressDir);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        ec = getConcatenatedPath(ROACH_LOG_ERROR, mediaTarballPath, CONCAT_FOUR_ARGS,
            metadataPrefix, ROCKSDB_META_DIR, bucketName, ROCKSDB_META_TAR);
        if (ec != EC_SUCCESS) {
            FREE(*localTarballPath);
            *localTarballPath = NULL;
            return ec;
        }

        return EC_SUCCESS;
    }

    /*
     * Restore one bucket's cvwbackup from media.
     * Downloads tarball from <metadataPrefix>/rocksdbMeta/<bucketName>/,
     * decompresses into kvstore/cvwrestore/<bucketName>/ to match
     * GetCvwRestoreKvPath() + GetDBPath() expected by kernel.
     */
    ERROR_CODE RestoreManager::RestoreOneBucketCvwbackup(const char *kvstoreBaseDir, const char *bucketName,
        DATANODE_METADATA *dnMeta, const char *metadataPrefix, const char *metaBaseDir)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *mediaTarballPath = NULL;
        char *localTarballPath = NULL;
        char localRestoreDir[MAXPGPATH] = {0};

        ec = PrepareCvwbackupPaths(kvstoreBaseDir, bucketName, metaBaseDir, metadataPrefix,
            localRestoreDir, &localTarballPath, &mediaTarballPath);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to prepare cvw backup paths for DN %s bucket %s, Error: %s",
                dnMeta->instanceName, bucketName, getErrmsg(ec));
            FREE(mediaTarballPath);
            FREE(localTarballPath);
            return ec;
        }

        LOGDEBUG("Download cvw backup for DN %s bucket %s: media=%s -> local=%s",
            dnMeta->instanceName, bucketName, mediaTarballPath, localTarballPath);
        ec = fineGrained::ReadFileFromMedia(localTarballPath, mediaTarballPath);
        if (ec != EC_SUCCESS) {
            LOGERROR("Download cvw backup tarball failed for DN %s bucket %s, Error: %s",
                dnMeta->instanceName, bucketName, getErrmsg(ec));
            goto END;
        }

        LOGDEBUG("Decompress cvw backup for DN %s bucket %s into %s",
            dnMeta->instanceName, bucketName, localRestoreDir);
        ec = fineGrained::DeCompressFineMetaFile(localTarballPath, localRestoreDir);
        if (ec != EC_SUCCESS) {
            LOGERROR("Decompress cvw backup tarball failed for DN %s bucket %s, Error: %s",
                dnMeta->instanceName, bucketName, getErrmsg(ec));
        }

        removeFile(localTarballPath);

    END:
        FREE(mediaTarballPath);
        FREE(localTarballPath);
        return ec;
    }

    ERROR_CODE RestoreManager::RestoreFilteredFilesParallelly(THREAD_CONTEXT *threadCtx)
    {
        ERROR_CODE ec = EC_SUCCESS;
        setProcessState(PARENT_PROC_SLOTID, PROC_RESTORING_FILTERED_FILES);

        if (IS_META_REVERT()) {
            ec = FillPortInAgentGlobalsMeta();
            if (ec != EC_SUCCESS) {
                LOGERROR("Failed to fill port in agent globals node metadata, msg: %s.", getErrmsg(ec));
                goto ERROR;
            }
            ec = fineGrained::InitCuObsTbsOid();
            if (ec != EC_SUCCESS) {
                LOGERROR("Failed to init cu_obs_tbs OID, Error: %s", getErrmsg(ec));
                goto ERROR;
            }
        }

        (void)updateAllChildProcState(PROC_RESTORING_FILTERED_FILES);

        if (IS_META_REVERT()) {
            ec = RestoreKVStoreBackupFiles(threadCtx);
            if (ec != EC_SUCCESS) {
                goto ERROR;
            }
            return ec;
        }

        ec = PerformFineRestore(PARENT_PROC_SLOTID);
        if (ec != EC_SUCCESS) {
            LOGERROR("Perform fine restore encounter failure");
            goto ERROR;
        }
        (void)waitForDiskWriterThread(XBSA_THREAD_STATE_FINISHED);
        setProcessState(PARENT_PROC_SLOTID, PROC_RESTORING_FILTERED_FILES_DONE);

        ec = waitForAllProcState(PROC_RESTORING_FILTERED_FILES_DONE, threadCtx);
        if (ec != EC_SUCCESS) {
            goto ERROR;
        }
        return EC_SUCCESS;

    ERROR:
        Destroy();
        setProcessState(PARENT_PROC_SLOTID, PROC_FAILURE);
        (void)waitForDiskWriterThread(XBSA_THREAD_STATE_ERROR);
        return ec;
    }

    ERROR_CODE RestoreManager::PerformFineRestore(int procId)
    {
        ERROR_CODE ec = EC_SUCCESS;
        errno_t rc = EOK;

        globals->wrkProgress = &(agentGlobals->destShMeta->wrkProgress[procId]);
        rc = memset_s(globals->wrkProgress, sizeof(WORK_PROGRESS), 0, sizeof(WORK_PROGRESS));
        securec_check_c(rc, "", "");

        ec = startDiskRestoreWriter();
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to start disk restore writer thread, Error: %s", getErrmsg(ec));
            return ec;
        }

        if (clioptions.eBackupType == BACKUP_MODE_FULL ||
            clioptions.eBackupType == BACKUP_MODE_INCREMENTAL) {
            ec = StartRestoreAllInstances(procId);
            if (ec != EC_SUCCESS) {
                return ec;
            }
            ec = PerformColStoreDataRestore(procId);
        } else {
            agentGlobals->threadPool = ThreadPool<BaseThread>::CreateThreadPool();
            ec = StartFineRestoreForDNInstances(procId);
            if (ec == EC_SUCCESS) {
                ec = StartFineRestoreForCNInstances(procId);
            }

            if (agentGlobals->threadPool->isShutdowned()) {
                LOGERROR("Some error happened, thread pool already shutdowned.");
                ec = EC_THREAD_POOL_SHUTDOWN_UNPEXPECTED;
            }
            agentGlobals->threadPool->shutdown();
            delete agentGlobals->threadPool;
        }
        return ec;
    }

    ERROR_CODE RestoreManager::StartFineRestoreForDNInstances(int procSlotId)
    {
        ERROR_CODE ulRet = EC_SUCCESS;
        uint32_t count = 0;
        bool isCoord = false;
        NODE_METADATA *meta = agentGlobals->nodeMetadata;
        char *archPath = NULL;
        char *dbPath = NULL;

        ulRet = HandleBaseNetbackupPath(meta);
        if (ulRet != EC_SUCCESS) {
            return ulRet;
        }

        for (count = 0; count < meta->datanodeCount; count++) {
            if (!FreeWorkProcessFound(isCoord, count, procSlotId, meta->datanodes[count].instanceName)) {
                continue;
            }

            if (SUPPORT_RESTORE_SWITCH_OVER) {
                if (agentGlobals->smgr->ReSetNBHostName(meta->datanodes[count].dataNBHostName,
                                                        globals->gaussHome, clioptions.bRestoreNewCluster) == false) {
                    return EC_SMGR_FAILED;
                }
            }

            ulRet = fineGrained::GenerateFineRestoreFilesList(meta->datanodes[count].instanceName, INSTANCE_DN, count);
            if (ulRet != EC_SUCCESS) {
                return ulRet;
            }

            for (size_t fileType = RESTORE_TYPE_ROW; fileType <= RESTORE_TYPE_GLOBAL; fileType++) {
                ulRet = PerformInstanceRestore(procSlotId, fileType, count, &meta, isCoord);
                if (ulRet != EC_SUCCESS) {
                    return ulRet;
                }
            }
            ulRet = GenerateRecoveryConfilePath(&dbPath, &archPath, GetDNRestoreDataPath(count), INSTANCE_DN,
                    meta->datanodes[count].datanodeId);
            if (ulRet != EC_SUCCESS) {
                break;
            }
            ulRet = createRecoveryConfFile(dbPath, archPath);
            FREE(dbPath);
            FREE(archPath);
        }

        FREE(dbPath);
        FREE(archPath);
        return ulRet;
    }

    ERROR_CODE RestoreManager::HandleBaseNetbackupPath(NODE_METADATA *meta)
    {
        ERROR_CODE ec = EC_SUCCESS;
        size_t count = 0;

        for (count = 0; count < meta->datanodeCount; count++) {
            if (clioptions.isAsymmetricRestore) {
                if (GetBackupNameByRestoreId(meta->datanodes[count].localInstanceId) == NULL) {
                    continue;
                }
            }
            ec = HandleNetbackupPath(&(meta->datanodes[count].localDataNBPath));
            if (ec != EC_SUCCESS) {
                return ec;
            }
        }

        if (clioptions.isPhyFineGrained) {
            return ec;
        }

        for (count = 0; count < meta->coordCount; count++) {
            ec = HandleNetbackupPath(&(meta->coord[count].localDataNBPath));
            if (ec != EC_SUCCESS) {
                return ec;
            }
        }

        return ec;
    }

    ERROR_CODE RestoreManager::HandleNetbackupPath(char **path)
    {
        int nRet = 0;
        char *netbackupPath = NULL;
        size_t fileSize = strlen(*path);

        if (!IsFineBackupType(clioptions.eBackupType)) {
            return EC_SUCCESS;
        }
        netbackupPath = (char *)MALLOC_ZERO(sizeof(char) * fileSize - COUNT_4);
        if (netbackupPath == NULL) {
            return EC_MEMALLOC_FAILURE;
        }

        nRet = strncpy_s(netbackupPath, fileSize - COUNT_4, *path, fileSize - COUNT_5);
        securec_check_c(nRet, "\0", "\0");
        FREE(*path);
        *path = netbackupPath;

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::StartFineRestoreForCNInstances(int procSlotId)
    {
        ERROR_CODE ulRet = EC_SUCCESS;

        if (clioptions.isPhyFineGrained) {
            // CN data does not need to be restored during physical-fine-grained restoration.
            return ulRet;
        }

        uint32_t count = 0;
        NODE_METADATA *meta = agentGlobals->nodeMetadata;

        for (count = 0; count < meta->coordCount; count++) {
            if (!FreeWorkProcessFound(true, count, procSlotId, meta->coord[count].instanceName)) {
                continue;
            }

            if (SUPPORT_RESTORE_SWITCH_OVER) {
                if (agentGlobals->smgr->ReSetNBHostName(meta->coord[count].cnDataNBHostName, globals->gaussHome,
                                                        clioptions.bRestoreNewCluster) == false) {
                    return EC_SMGR_FAILED;
                }
            }

            for (size_t fileType = RESTORE_TYPE_ROW; fileType <= RESTORE_TYPE_COL; fileType++) {
                ulRet = PerformInstanceRestore(procSlotId, fileType, count, &meta, true);
                if (ulRet != EC_SUCCESS) {
                    return ulRet;
                }
            }
        }
        return ulRet;
    }

    ERROR_CODE RestoreManager::PerformInstanceRestore(int procSlotId, size_t fileType, size_t count,
        NODE_METADATA **metaData, bool isCoord)
    {
        ERROR_CODE retCode = EC_SUCCESS;
        NODE_METADATA *meta = *metaData;
        RESTORE_INSTANCE_NB_INFO restoreInsInfo;
        GS_INSTANCE_TYPE eInstType = isCoord ? INSTANCE_CN : INSTANCE_DN;
        uint32_t instanceId = isCoord ? meta->coord[count].coordinatorId : meta->datanodes[count].datanodeId;
        char *baseNetbackupPath = isCoord ? meta->coord[count].localDataNBPath : meta->datanodes[count].localDataNBPath;
        char *instanceName =  isCoord ? meta->coord[count].instanceName : meta->datanodes[count].instanceName;

        retCode = GetNetbackupPath(&(restoreInsInfo.hostToNetbackupMap[fileType].netbackupPath),
            baseNetbackupPath, fileType);
        if (retCode != EC_SUCCESS) {
            LOGERROR("Failed to get backup path when restore instance %u, msg: %s", instanceId, getErrmsg(retCode));
            return retCode;
        }

        LOGINFO("Restoring instance %u, file type: %zu, netBackupPath:%s, baseNetbackupPath:%s",
            instanceId, fileType, restoreInsInfo.hostToNetbackupMap[fileType].netbackupPath, baseNetbackupPath);

        retCode = RestoreFineInstanceFileList(restoreInsInfo.hostToNetbackupMap[fileType].netbackupPath,
            eInstType, fileType, instanceId, instanceName);
        LOGINFO("Restored instance %u, file type: %zu, result: %s", instanceId, fileType, getErrmsg(retCode));
        FREE(restoreInsInfo.hostToNetbackupMap[fileType].netbackupPath);
        return retCode;
    }

    ERROR_CODE RestoreManager::GetNetbackupPath(char **netbackupPath, char *path, size_t fileType)
    {
        ERROR_CODE ec = EC_SUCCESS;

        if (!IsFineBackupType(clioptions.eBackupType)) {
            return EC_SUCCESS;
        }

        if (fileType == RESTORE_TYPE_ROW) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, netbackupPath, CONCAT_FOUR_ARGS, path, "data", clioptions.dbName, "row");
        } else if (fileType == RESTORE_TYPE_COL) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, netbackupPath, CONCAT_FOUR_ARGS, path, "data", clioptions.dbName, "col");
        } else if (fileType == RESTORE_TYPE_CLOG) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, netbackupPath, CONCAT_TWO_ARGS, path, "xact");
        } else if (fileType == RESTORE_TYPE_ARC) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, netbackupPath, CONCAT_TWO_ARGS, path, "archive");
        } else if (fileType == RESTORE_TYPE_GLOBAL) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, netbackupPath, CONCAT_TWO_ARGS, path, "global");
        }

        return ec;
    }

    ERROR_CODE RestoreManager::RestoreFineInstanceFileList(char *netbackupPath, GS_INSTANCE_TYPE eInstType,
                            size_t fileType, uint32_t instanceId, char *instanceName)
    {
        ERROR_CODE ulRet = EC_SUCCESS;
        char listFilePath[MAX_FG_PATH_LEN] = {0};
        parray *fileList = NULL;
        DBFILELISTCATALOG dbFileList = { { NULL, NULL }, { NULL, NULL }, { NULL, NULL }, { NULL, NULL } };
        GS_FILE_TYPE eGSFileType = GetFineGSFileType(fileType);

        if ((eGSFileType == FILE_TYPE_ROW || eGSFileType == FILE_TYPE_COL || eGSFileType == FILE_TYPE_GLOBAL)) {
            if (eInstType == INSTANCE_CN) {
                LOGINFO("instance %u is coordinator node, restore file type is %s, no need to prepare rch filelist.",
                         instanceId, g_gsFileTypeToName[eGSFileType]);
                return EC_SUCCESS;
            }
        }

        ulRet = openFilesForDBList(&dbFileList, NULL, ROACH_FILE_LIST_ALL);
        if (ulRet != EC_SUCCESS) {
            return ulRet;
        }

        FormatBackupNetPath(listFilePath, netbackupPath, MAX_FG_PATH_LEN);

        LOGINFO("Prepare to get file list of \"%s\"", listFilePath);
        fileList = agentGlobals->smgr->ListFiles(NULL, listFilePath, NULL);
        if (fileList == NULL) {
            LOGERROR("List file failed, please check memory limitation or user permissions.");
            return EC_SMGR_FAILED;
        }

        parrayQsort(fileList, CompareObjectInfoPath);
        FillDataTypeForFileList(fileList, eGSFileType, eInstType, instanceId);

        LOGINFO("Before filter rch list for fine restore, instance: %u", instanceId);
        ulRet = fineGrained::ReadFineFileList(instanceName, eInstType, eGSFileType,
                                                             (fileType == RESTORE_TYPE_COL), fileList);
        /* check ReadFineFileList result to avoid silent failure */
        if (ulRet != EC_SUCCESS) {
            goto END;
        }
        LOGINFO("After filter rch list for fine restore, instance: %u", instanceId);
        /* restore data files using filelist. */
        ulRet = RestoreDataFileFromFileList(fileList);
        if (ulRet != EC_SUCCESS) {
            goto END;
        }

        /* only main dn restore obs cu files is ok */
        if (clioptions.isPhyFineGrained && fileType == RESTORE_TYPE_COL && eInstType == INSTANCE_DN) {
            const std::vector<RestoreObsFileInfo> filterObsFiles = agentGlobals->restoreMgr->GetFilterObsFilesList();
            ulRet = RestoreObsDataFileFromFileList(!IS_INCRE_FINERESTORE(), filterObsFiles, instanceName);
        }
END:
        parrayWalk(fileList, ObjectInfoFree);
        parrayFree(fileList);
        freeRemoveDBListFiles(&dbFileList);
        fineGrained::CloseFineFileList();

        return ulRet;
    }

    GS_FILE_TYPE RestoreManager::GetFineGSFileType(size_t fileType)
    {
        if (fileType == RESTORE_TYPE_ROW) {
            return FILE_TYPE_ROW;
        }
        if (fileType == RESTORE_TYPE_ARC) {
            return FILE_TYPE_XLOG;
        }
        if (fileType == RESTORE_TYPE_CLOG) {
            return FILE_TYPE_CLOG;
        }
        if (fileType == RESTORE_TYPE_COL) {
            return FILE_TYPE_COL;
        }
        if (fileType == RESTORE_TYPE_GLOBAL) {
            return FILE_TYPE_GLOBAL;
        }
        return FILE_TYPE_INVALID;
    }

    ERROR_CODE RestoreManager::FilterAndRebuildRestorePath(char **restoreFileName, bool *skipWrite,
                                                                         void *restoreFile)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *oldBasePath = NULL;
        char *newBasePath = NULL;
        FilterRelation *instFilter = NULL;
        ObjectInfo *objectInfo = (ObjectInfo *)restoreFile;

        ec = PrepareInstMetaForFilter(objectInfo, &oldBasePath, &instFilter, &newBasePath);
        if (ec != EC_SUCCESS) {
            LOGERROR("filter file %s failed for preparing inst failed, Error: %s", *restoreFileName, getErrmsg(ec));
            return ec;
        }

        LOGDEBUG("Fine restore checking filtered files to restore: %s", *restoreFileName);
        ec = DecideIfFileFiltered(*restoreFileName, instFilter, skipWrite);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to decide if file %s satisfy fine-grained target, Error: %s", *restoreFileName, getErrmsg(ec));
            return ec;
        }

        if (!(*skipWrite)) {
            LOGDEBUG("File(%s) satisfy fine grained restore target, start rewrite restore path, base path is %s", *restoreFileName, oldBasePath);
            ec = RewriteRestorePath(restoreFileName, oldBasePath, newBasePath);
            if (ec != EC_SUCCESS) {
                LOGERROR("Failed to rewrite file %s restore path, Error: %s", *restoreFileName, getErrmsg(ec));
                return ec;
            }
        }

        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::PrepareInstMetaForFilter(ObjectInfo *objInfo, char **basePath,
                                                        FilterRelation **instFilter, char **newBasePath)
    {
        GS_INSTANCE_TYPE instType = objInfo->instanceType;
        uint32_t instId = objInfo->instanceId;
        NODE_METADATA *meta = agentGlobals->nodeMetadata;
        NODE_METADATA *restoreMeta = agentGlobals->currNodeMetadata;
        bool isCoord = instType == INSTANCE_CN ? true : false;
        uint32_t idx = 0;

        if (isCoord) {
            *basePath = meta->coord->localDataPath;
            if (SUPPORT_RESTORE_SWITCH_OVER) {
                *newBasePath = restoreMeta->coord->localDataPath;
            }
            *instFilter = m_cnFilter;
        } else {
            for (idx = 0; idx < meta->datanodeCount; idx++) {
                if (instId == meta->datanodes[idx].datanodeId) {
                    if (clioptions.isAsymmetricRestore) {
                        *basePath = GetDataDirByBackupId(instId);
                    } else {
                        *basePath = meta->datanodes[idx].localDataPath;
                    }
                    if (SUPPORT_RESTORE_SWITCH_OVER) {
                        *newBasePath = restoreMeta->datanodes[idx].localDataPath;
                    }
                    *instFilter = &(m_dnFilter[idx]);
                    break;
                }
            }
            if (idx == meta->datanodeCount) {
                LOGERROR("Restore file does not match any datanode, whose id is %u, objname = %s", instId,
                    objInfo->objectName);
                return EC_FG_INSTINFO_INVALID;
            }
        }
        return EC_SUCCESS;
    }

    /*
     * Analyze if the file in buffer should be written to disk in fine grained restore
     */
    ERROR_CODE RestoreManager::DecideIfFileFiltered(char *fileName, FilterRelation *instFilter, bool *skipWrite)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *tailName = NULL;
        char *relfileNodeStr = NULL;
        char *tempFile = STRDUP(fileName);
        uint32_t relfileNode = 0;

        if (tempFile == NULL) {
            return EC_MEMALLOC_FAILURE;
        }

        /* pattern 1: Filter Specified path for Fine-Grained */
        if (FilterSpecifyPathForFG(tempFile, skipWrite)){
            goto END;
        }

        /*
         * pattern 2: /datapath/relfilenode, for example ..../16384, "16384" in filter list
         * pattern 3: /datapath/relfilenode.X, for example ..../16384.1, "16384" in filter list
         * pattern 4: /datapath/relfilenode_CY.Z, for example ../16384_C1.0, "16384" in filter list
         */
        tailName = strrchr(tempFile, '/');
        if (tailName == NULL) {
            *skipWrite = true;
            LOGERROR("Find Invalid file path when filtering: %s", fileName);
            ec = EC_FG_INVALID_FILEPATH;
            goto END;
        }

        tailName += 1; // skip '/'
        relfileNodeStr = strtok(tailName, "_");
        if (relfileNodeStr != NULL) {
            relfileNodeStr = strtok(tailName, ".");
        }
        if (relfileNodeStr == NULL) {
            relfileNodeStr = tailName;
        }

        /* relfileNodeStr must be pure number string */
        if (strspn(relfileNodeStr, "0123456789") != strlen(relfileNodeStr)) {
            LOGDEBUG("Fine restore skip due to not relfilenode, rel: %s", tempFile);
            *skipWrite = true;
            goto END;
        }

        relfileNode = atoi(relfileNodeStr);
        if (FindRelFileNodeInList(relfileNode, instFilter)) {
            *skipWrite = false;
        } else {
            LOGDEBUG("Fine restore skip due to not in list, rel: %s", relfileNodeStr);
            *skipWrite = true;
        }

    END:
        FREE(tempFile);
        return ec;
    }

    bool RestoreManager::FindRelFileNodeInList(uint32_t relfileNode, FilterRelation *instFilter)
    {
        size_t cnt = parrayNum(instFilter->filterList);

        for (uint32_t idx = 0; idx < cnt; idx++) {
            TableMapInfo *table = (TableMapInfo *)parrayGet(instFilter->filterList, idx);
            size_t relCnt = parrayNum(table->relatedRels);

            for (uint32_t jdx = 0; jdx < relCnt; jdx++) {
                RelatedRelationInfo *info = (RelatedRelationInfo *)parrayGet(table->relatedRels, jdx);

                if (relfileNode == info->relfileNode) {
                    return true;
                }
            }
        }
        return false;
    }

    ERROR_CODE RestoreManager::RewriteRestorePath(char **filePath, char *oldBasePath, char *curBasePath)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *newfilePath = NULL;
        char *parentDir = NULL;

        if (oldBasePath == NULL || (curBasePath == NULL && NET_MEDIA_TYPE)) {
            LOGINFO("Failed to get instance base path");
            return EC_FG_INSTINFO_INVALID;
        }

        ec = GetNewFilePath(*filePath, oldBasePath, curBasePath, &newfilePath);
        if (ec != EC_SUCCESS) {
            LOGERROR("failed to generate new path for fine grained restore, Error: %s", getErrmsg(ec));
            FREE(newfilePath);
            return ec;
        }
        FREE(*filePath);
        *filePath = newfilePath;

        parentDir = STRDUP(newfilePath);
        if (parentDir == NULL) {
            LOGERROR("String duplication failed for path %s", newfilePath);
            return EC_STRING_COPY_FAILURE;
        }
        parentDir = dirname(parentDir);
        ec = createDirIfNotEmpty(parentDir);
        if (ec != EC_SUCCESS && ec != EC_DIR_ALREADY_EXISTS && ec != EC_CONTENT_EXIST) {
            LOGERROR("Folder create failed [%s], Error: %s", parentDir, getErrmsg(ec));
            FREE(parentDir);
            return ec;
        }

        FREE(parentDir);
        return EC_SUCCESS;
    }

    ERROR_CODE RestoreManager::GetNewFilePath(char *filepath, char *oldBasePath, char *curBasePath, char **newfilePath)
    {
        ERROR_CODE ec = EC_SUCCESS;
        char *ret = NULL;
        char relStr[MAX_PATH_LEN] = {0};
        errno_t rc = EOK;

        /*
        * table space path will be different, need adapt for pg_tblspc.
        * pg_tblspc relation file will be restored to instance/restore_temp/dboid/relfilenode.
        */
        ret = strstr(filepath, TABLESPACE_VERSION_DIRECTORY);
        if (ret == NULL) {
            rc = snprintf_s(relStr, MAX_PATH_LEN, MAX_PATH_LEN - 1, "%s", filepath + strlen(oldBasePath) + 1);
        } else {
            rc = snprintf_s(relStr, MAX_PATH_LEN, MAX_PATH_LEN - 1, "%s/%s", "base", strstr(ret, "/") + 1);
        }
        securec_check_ss_c(rc, "", "");

        if (SUPPORT_RESTORE_SWITCH_OVER) {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, newfilePath, PARAM_COUNT_THREE, curBasePath, RESTORE_TEMP_LOCATION,
                                    relStr);
        } else {
            ec = getConcatenatedPath(ROACH_LOG_ERROR, newfilePath, PARAM_COUNT_THREE, oldBasePath, RESTORE_TEMP_LOCATION,
                                    relStr);
        }

        return ec;
    }

}
