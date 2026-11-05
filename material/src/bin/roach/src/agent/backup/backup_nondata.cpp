/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2022-2022. All rights reserved.
 *
 * Copy non-data files from given data directory and send to XBSA layer.
 */
#include <stdio.h>

#include "c.h"

#include "backup.h"
#include "backup/backup_cm.h"
#include "backup/backup_config.h"
#include "backup/backup_data.h"
#include "backup/backup_dn_standby.h"
#include "backup/backup_gtm.h"
#include "backup/backup_reader.h"
#include "backup/backup_sender.h"
#include "backup/backup_utils.h"
#include "backup/backup_xlog.h"
#include "buffer.h"
#include "common_utils.h"
#include "copy.h"
#include "error_codes.h"
#include "file_list.h"
#include "gauss_libpq.h"
#include "gauss_utils.h"
#include "lock.h"
#include "master_sm.h"
#include "resume_backup.h"
#include "resume_backup_utils.h"
#include "roach_agent.h"
#include "roach_agent_append_inc_filelist.h"
#include "roach_agent_handle.h"
#include "roach_common.h"
#include "roach_common_config.h"
#include "roach_log.h"
#include "roach_process.h"
#include "roach_process_dfs.h"
#include "roach_progress.h"
#include "roach_stby_cluster_backup.h"
#include "smgr_utils.h"
#include "storage_manager.h"
#include "threads.h"
#include "xbsa_file_appender.h"
#include "validate_utils.h"
#include "backup/backup_nondata.h"
#include "roach_dependency.h"
#include "fine_agent.h"
#include "fine_common.h"
#include "fine_meta_revert.h"
#include "file_utils.h"

#define PREPARE_NODATA_FILELIST()                                                         \
    do {                                                                                  \
        if (!agentGlobals->skipFileList && !IS_FULL_AT_TWO_PAHSE()) {                     \
            ulRet = agentGlobals->fileListObject->PrepareFileList(path, eFileType, true); \
            if (ulRet != EC_SUCCESS) {                                                    \
                return ulRet;                                                             \
            }                                                                             \
        }                                                                                 \
    } while (0)

STATIC ERROR_CODE BackupDDLListWithRetry(FILE_TYPE eFileType, char *netbackupPath,
                                         void *vMeta, bool bIsCoord, char *remoteHostIp);

STATIC ERROR_CODE BackupDDLList(ROACH_APPENDER_FILE **fileAppender, void *vMeta, bool bIsCoord, char *remoteHostIp);

void presetupAndBackupNonDataFiles_printLogs(char *path, FILE_TYPE eFileType)
{
    switch (eFileType) {
        case BKP_FILE_TYPE_SRVLOG: {
            LOGINFO("Copying log files from %s\n", path);
            break;
        }

        case BKP_FILE_TYPE_CONF: {
            LOGINFO("Copying config files from %s\n", path);
            break;
        }

        case BKP_FILE_TYPE_ETCD:
        case BKP_FILE_TYPE_GTM:
        case BKP_FILE_TYPE_CM:
        case BKP_FILE_TYPE_LIB: {
            LOGINFO("Copying non-data-instance files from %s\n", path);
            break;
        }

        default:  // should not come to here
        {
            ASSERT(0);
            LOGINFO("Copying non-data files from %s\n", path);
            break;
        }
    }
}

/*
 * Backup specific config or bin/tde files, retry if it fails
 */
STATIC ERROR_CODE backupSpecificFilesWithRetry(
    const char *dataDir, FILE_TYPE eFileType, char *netbackupPath, char *remoteHostIp)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    FILE_TYPE fileType = BKP_FILE_TYPE_CONF;
    ROACH_APPENDER_FILE *fileAppender = NULL;
    bool checkNetBackupPathFailed = false;

    if (atomic_read(&globals->isShutingDown) || parentProcessInShutdown()) {
        return EC_SHUTDOWN_IN_PROGRESS;
    }

    LOGINFO("Backup config files with retry enter.");

    ulRet = checkDirPathInitXBSAFileAppender(
        &fileAppender, &netbackupPath, fileType, &checkNetBackupPathFailed, remoteHostIp, NULL);
    if (checkNetBackupPathFailed) {
        return ulRet;
    }

    setReadWriteState(READER_WRITER_STATE_PROCESSING);

    if (IS_FULL_AT_TWO_PAHSE()) {
        ulRet = EC_SUCCESS;
    } else {
        if (BKP_FILE_TYPE_CONF == eFileType) {
            /* Backup the configuration files. */
            ulRet = backupConfFiles(dataDir, &fileAppender, remoteHostIp);
        }
    }
    FreeXbsaAppenderFile(&fileAppender);
    if (ulRet == EC_SUCCESS) {
        ulRet = waitTillTxnCommitted();
        if (ulRet != EC_FAIL_RETRY_AGAIN) {
            return ulRet;
        }
        setReadWriteState(READER_WRITER_STATE_FAIL_RETRY_WAIT);
    } else if (checkReadWriteStateIsValid()) {
        return ulRet;
    }

    ulRet = waitTillReaderNWriterDetect();
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    /* Only clear sender content. readers are not used for conf files */
    clearBuffer(agentGlobals->backupSender->bufferCxt);
    threadSleep(clioptions.retryWaitTime * THREAD_SLEEP_ONE_SECOND);

    LOGINFO("Backup specific files with retry leave.");

    return ulRet;
}

STATIC GS_INSTANCE_TYPE getInstanceTypeFromFileType(FILE_TYPE eFileType)
{
    GS_INSTANCE_TYPE instType;

    switch (eFileType) {
        case BKP_FILE_TYPE_GTM:
            instType = INSTANCE_GTM;
            break;

        case BKP_FILE_TYPE_CM:
            instType = INSTANCE_CM;
            break;

        case BKP_FILE_TYPE_ETCD:
            instType = INSTANCE_ETCD;
            break;

        case BKP_FILE_TYPE_LIB:
            instType = INSTANCE_LIB;
            break;

        default:
            instType = INSTANCE_DN;
            break;
    }

    return instType;
}

STATIC ERROR_CODE backupNonDataFilesWithRetry(
    const char *path, FILE_TYPE eFileType, char **netbackupPath, char *remoteHostIp)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    ROACH_APPENDER_FILE *fileAppender = NULL;
    bool checkNetBackupPathFailed = false;
    GS_INSTANCE_TYPE instType;

    if (atomic_read(&globals->isShutingDown) || parentProcessInShutdown()) {
        return EC_SHUTDOWN_IN_PROGRESS;
    }

    LOGINFO("Backup non data files with retry enter.");

    instType = getInstanceTypeFromFileType(eFileType);

    ulRet = checkDirPathInitXBSAFileAppender(
        &fileAppender, netbackupPath, eFileType, &checkNetBackupPathFailed, remoteHostIp, NULL);
    if (checkNetBackupPathFailed) {
        FreeXbsaAppenderFile(&fileAppender);
        return ulRet;
    }

    setReadWriteState(READER_WRITER_STATE_PROCESSING);
    DeleteFileListObject(&agentGlobals->fileListObject);
    agentGlobals->fileListObject = BuildFileListObject(InvalidXLogRecPtr, InvalidXLogRecPtr, instType, NULL);
    if (agentGlobals->fileListObject == NULL) {
        LOGERROR("Failed to create file list object for other instance.");
        return EC_FILE_LIST_FAILED;
    }

    PREPARE_NODATA_FILELIST();

    /* Backup non data files */
    if (IS_FULL_AT_TWO_PAHSE()) {
        ulRet = EC_SUCCESS;
    } else {
        ulRet =
            backupDataFiles(instType, path, eFileType, &fileAppender, (char *)REST_INSTANCE, NULL, false, remoteHostIp);
    }
    FreeXbsaAppenderFile(&fileAppender);
    if (ulRet == EC_SUCCESS) {
        ulRet = waitTillTxnCommitted();
        if (ulRet != EC_FAIL_RETRY_AGAIN) {
            return ulRet;
        }
        setReadWriteState(READER_WRITER_STATE_FAIL_RETRY_WAIT);
    } else if (checkReadWriteStateIsValid()) {
        return ulRet;
    }

    ulRet = waitTillReaderNWriterDetect();
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    /* Clear reader, appender and sender content */
    ulRet = flushReaderContents(true, remoteHostIp, NULL, INSTANCE_CLUSTERCONF);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    clearBuffer(agentGlobals->backupSender->bufferCxt);
    threadSleep(clioptions.retryWaitTime * THREAD_SLEEP_ONE_SECOND);

    LOGINFO("Backup non data files with retry leave.");

    return ulRet;
}

/*
 * Perform presetupAndBackupNonDataFiles
 * Phases:
 * Append src path from node and netbackup path to the list
 * Issue start backup in server
 * Copy the data files
 */
ERROR_CODE presetupAndBackupNonDataFiles(char *path, FILE_TYPE eFileType, char **netbackupPath, char *remoteHostIp)
{
    ERROR_CODE ulRet = EC_SUCCESS;

    presetupAndBackupNonDataFiles_printLogs(path, eFileType);
    if (isResumeBkp()) {
        if (agentGlobals->lastResumeBkpState <= BROADCAST_BACKUP_OTHER_FILES_RESUMEBKP) {
            /* Remove rch files. */
            LOGINFO("Remove directory %s.", *netbackupPath);
            (void)removeDirectory(*netbackupPath, false, NULL, NULL);

            /* Remove remote files for resume backup. */
            if (clioptions.remoteMasterIp != NULL) {
                ulRet = removeRemotExistFile(*netbackupPath, remoteHostIp);
                if (ulRet != EC_SUCCESS) {
                    return ulRet;
                }
            }
        } else {
            char *instanceName = NULL;

            ulRet = getResumeBkpInstanceName(*netbackupPath, &instanceName, eFileType);
            if (ulRet != EC_SUCCESS) {
                return ulRet;
            }
            LOGINFO("[RESUME BACKUP INFO][RESUME BACKUP SKIP] instance[%s] skip the bkpState [BROADCAST_BACKUP_OTHER_FILES_RESUMEBKP], path: %s, function: presetupAndBackupNonDataFiles", instanceName, path);
            ulRet = GetResumeBackupOption(clioptions.mediaType, instanceName, true, remoteHostIp);

            FREE(instanceName);
            return ulRet;
        }
    }

    if (BKP_FILE_TYPE_CONF == eFileType) {
        /* Backup configuration files. */
        ulRet = backupSpecificFilesWithRetry(path, eFileType, *netbackupPath, remoteHostIp);
        if (ulRet != EC_SUCCESS) {
            FREE(*netbackupPath);
            return ulRet;
        }
    } else {
        ulRet = backupNonDataFilesWithRetry(path, eFileType, netbackupPath, remoteHostIp);
        if (ulRet != EC_SUCCESS) {
            FREE(*netbackupPath);
            return ulRet;
        }
    }

    return EC_SUCCESS;
}

STATIC ERROR_CODE BackupDDLList(ROACH_APPENDER_FILE **fileAppender,
        void *vMeta, bool bIsCoord, char *remoteHostIp)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    GS_INSTANCE_TYPE instType;

    if (bIsCoord) {
        instType = INSTANCE_CN;
    } else {
        instType = INSTANCE_DN;
    }

    LOGINFO("Enter backup DDL list");
    ulRet = appendIncrementFiles(RCH_DDL_INCREMENTAL_FILE, fileAppender, vMeta, bIsCoord, remoteHostIp);
    if (EC_SUCCESS != ulRet) {
        goto END;
    }

    ulRet = flushReaderContents(false, remoteHostIp, vMeta, instType);
    if (EC_SUCCESS != ulRet) {
        goto END;
    }
    ulRet = endXbsaAppenderFile(fileAppender, true);

END:
    LOGINFO("Leave backup DDL list, bIsCoord=%d", bIsCoord);
    return ulRet;
}

ERROR_CODE BackupDDLListWithRetry(FILE_TYPE eFileType, char *netbackupPath,
                                  void *vMeta, bool bIsCoord, char *remoteHostIp)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    ROACH_APPENDER_FILE *fileAppender = NULL;
    bool checkNetBackupPathFailed = false;
    GS_INSTANCE_TYPE instanceType;
    errno = 0;
    if (atomic_read((int *)&globals->isShutingDown) || parentProcessInShutdown()) {
        return EC_SHUTDOWN_IN_PROGRESS;
    }

    LOGINFO("Backup DDL list with retry enter.");
    if (bIsCoord) {
        instanceType = INSTANCE_CN;
    } else {
        instanceType = INSTANCE_DN;
    }

    ulRet = checkDirPathInitXBSAFileAppender(&fileAppender, &netbackupPath, eFileType,
                                             &checkNetBackupPathFailed, remoteHostIp, nullptr);
    if (checkNetBackupPathFailed) {
        return ulRet;
    }
    setReadWriteState(READER_WRITER_STATE_PROCESSING);

    ulRet = BackupDDLList(&fileAppender, vMeta, bIsCoord, remoteHostIp);

    FreeXbsaAppenderFile(&fileAppender);
    if (ulRet == EC_SUCCESS) {
        ulRet = waitTillTxnCommitted();
        if (ulRet != EC_FAIL_RETRY_AGAIN) {
            return ulRet;
        }
        setReadWriteState(READER_WRITER_STATE_FAIL_RETRY_WAIT);
    } else if (checkReadWriteStateIsValid()) {
        return ulRet;
    }

    ulRet = waitTillReaderNWriterDetect();
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    /* Clear reader, appender and sender content */
    ulRet = flushReaderContents(true, remoteHostIp, vMeta, instanceType);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    clearBuffer(agentGlobals->backupSender->bufferCxt);
    threadSleep(clioptions.retryWaitTime * THREAD_SLEEP_ONE_SECOND);
    spin_lock(&agentGlobals->progressLock);
    globals->wrkProgress->totalData = 0;
    globals->wrkProgress->copiedData = 0;
    spin_unlock(&agentGlobals->progressLock);

    LOGINFO("Backup DDL list with retry leave.");
    return ulRet;
}

ERROR_CODE PresetupAndBackupDDL(void *vMeta, const void *priorMeta, bool bIsCoord, bool bIsSwitch)
{
    char *dataLocalPath = NULL;
    char *remoteHostIp  = NULL;
    char *instanceName  = NULL;
    XLogRecPtr cbmStart;

    if (bIsCoord) {
        COORD_METADATA *meta = (COORD_METADATA *)vMeta;
        remoteHostIp = GetRemoteHostIpForBackup(INSTANCE_CN);
        instanceName = meta->instanceName;
        dataLocalPath = meta->localDataPath;
        cbmStart = ((COORD_METADATA *)priorMeta)->startLsn;
    } else {
        DATANODE_METADATA *meta = (DATANODE_METADATA *)vMeta;
        remoteHostIp = meta->remoteIp;
        instanceName = meta->instanceName;
        dataLocalPath = meta->localDataPath;
        cbmStart = bIsSwitch ? ((STANDBY_METADATA *)priorMeta)->startLsn : ((DATANODE_METADATA *)priorMeta)->startLsn;
    }

    XLogRecPtr barrierLsn = InvalidXLogRecPtr;
    CommitSeqNo barrierCSN = InvalidXLogRecPtr;
    uint64 oldestXmin;
    ERROR_CODE ulRet = getInstanceBarrierLsn(dataLocalPath, &barrierLsn, &barrierCSN, &oldestXmin);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }

    DeleteFileListObject(&agentGlobals->fileListObject);
    GS_INSTANCE_TYPE instanceType = bIsCoord ? INSTANCE_CN : INSTANCE_DN;
    agentGlobals->fileListObject = BuildFileListObject(cbmStart, barrierLsn, instanceType, vMeta);
    if (agentGlobals->fileListObject == NULL) {
        LOGERROR("Failed to create ddl list object for instance %s.", instanceName);
        return EC_FILE_LIST_FAILED;
    }

    ulRet = agentGlobals->fileListObject->PrepareFileList(dataLocalPath, BKP_FILE_TYPE_DDL, true);
    if (ulRet != EC_SUCCESS) {
        LOGERROR("Failed to prepare ddl list for instance %s.", instanceName);
        return ulRet;
    }

    char *netbackupPath = NULL;
    ulRet = getNetbackupPath(dataLocalPath, dataLocalPath, BKP_FILE_TYPE_DDL, instanceName, &netbackupPath);
    ulRet = (ulRet != EC_SUCCESS) ? ulRet :
            BackupDDLListWithRetry(BKP_FILE_TYPE_DDL, netbackupPath, vMeta, bIsCoord, remoteHostIp);

    FREE(netbackupPath);
    return ulRet;
}

ERROR_CODE BackupDDLForDN(int procSlotId, NODE_METADATA* meta)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    int prior_inst_pos = 0;
    size_t loopCount = meta->datanodeCount * clioptions.parallelPerInstance;
    for (size_t shmemSlotIdx = 0; shmemSlotIdx < loopCount; shmemSlotIdx++) {
        int dnIdx = GetPhysicalInstIdx(shmemSlotIdx);
        if (!isInstanceAllotedForMyProc(shmemSlotIdx, agentGlobals->destShMeta->instDnInfo,
                                        agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }
        resetInstanceInfo();
        initTaskInfo(agentGlobals->destShMeta->instDnInfo, PROGRESS_DDL_START_STATE);
        IdentifyMatchedPriorInstPos(&(meta->datanodes[dnIdx]), &prior_inst_pos);
        if (prior_inst_pos == -1) {
            IdentifyMatchedPriorStandbyPos(&(meta->datanodes[dnIdx]), &prior_inst_pos);
            if (prior_inst_pos == -1) {
                LOGERROR("Datanode %s cannot be found in  %s.", meta->datanodes[dnIdx].instanceName,
                         ROACHMASTERPRIORMETAFILE);
                return EC_AGENT_METADATA_FAILED;
            } else {
                ulRet = PresetupAndBackupDDL((void *) (&(meta->datanodes[dnIdx])),
                                             (void *) &(agentGlobals->priorNodeMetadata->standbys[prior_inst_pos]),
                                             false, true);
            }
        } else {
            ulRet = PresetupAndBackupDDL((void *) (&(meta->datanodes[dnIdx])), (void *) &
                    (agentGlobals->priorNodeMetadata->datanodes[prior_inst_pos]), false, false);
        }

        if (EC_SUCCESS != ulRet) {
            return ulRet;
        }

        /* For progress information */
        updateTaskInfo(shmemSlotIdx, agentGlobals->destShMeta->instDnInfo, PROGRESS_DDL_DONE_STATE);
        UPDATE_FINISHED_INSTANCES(procSlotId);
    }
    return ulRet;
}


ERROR_CODE BackupDDLForCN(int procSlotId, NODE_METADATA* meta)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    size_t loopCount = meta->coordCount * clioptions.parallelPerInstance;
    for (size_t shmemSlotIdx = 0; shmemSlotIdx < loopCount; shmemSlotIdx++) {
        int cnIdx = GetPhysicalInstIdx(shmemSlotIdx);
        if (meta->coord[cnIdx].isPrimaryCn == false && globals->remoteHostIp != NULL) {
            LOGINFO("Current cn %d is not primary cn", meta->coord[cnIdx].coordinatorId);
            continue;
        }
        if (!isInstanceAllotedForMyProc(shmemSlotIdx, agentGlobals->destShMeta->instCnInfo,
                                        agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }
        resetInstanceInfo();
        initTaskInfo(agentGlobals->destShMeta->instCnInfo, PROGRESS_DDL_START_STATE);
        ulRet = PresetupAndBackupDDL((void *) (&(meta->coord[cnIdx])),
                                     (void *) &(agentGlobals->priorNodeMetadata->coord[cnIdx]), true, false);

        if (EC_SUCCESS != ulRet) {
            return ulRet;
        }

        /* For progress information */
        updateTaskInfo(shmemSlotIdx, agentGlobals->destShMeta->instCnInfo, PROGRESS_DDL_DONE_STATE);
        UPDATE_FINISHED_INSTANCES(procSlotId);
    }
    return ulRet;
}

ERROR_CODE CopyDDLList(int procSlotId)
{
    ERROR_CODE ulRet = EC_SUCCESS;
    NODE_METADATA *meta = NULL;

    INIT_STATISTIC_TIME();
    START_TIME();

    meta = agentGlobals->nodeMetadata;

    LOGINFO("Backup DDL list for master DN");
    ulRet = BackupDDLForDN(procSlotId, meta);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }
    LOGINFO("BackupDDLForDN after DN");

    LOGINFO("Backup DDL list for CN");
    ulRet = BackupDDLForCN(procSlotId, meta);
    if (ulRet != EC_SUCCESS) {
        return ulRet;
    }
    LOGINFO("BackupDDLForCN after CN");

    END_TIME();
    PRINT_TOTAL_TIME("BACKUP DDL list TIMES");
    return EC_SUCCESS;
}

STATIC ERROR_CODE CopyNonDataFileBackup(void)
{
    ERROR_CODE ec = EC_SUCCESS;

    // Copy Gtm files
    setCurrentBackupFileType(GTM_FILE_TYPE);
    resetInstanceInfo();
    ec = CopyGtmFiles();
    if (ec != EC_SUCCESS) {
        LOGINFO("Fail to gtm files when backup non data files, msg: %s", getErrmsg(ec));
        return ec;
    }

    // Roach will not take backup of ETCD files - removed the code for etcd backup - 28/11/2017

    // Copy cmserver files
    setCurrentBackupFileType(CM_FILE_TYPE);
    resetInstanceInfo();
    ec = CopyCmFiles();
    if (ec != EC_SUCCESS) {
        LOGINFO("Fail to copy cm files when backup non data files, msg: %s", getErrmsg(ec));
        return ec;
    }

    // Copy Lib files
    setCurrentBackupFileType(LIB_FILE_TYPE);
    resetInstanceInfo();
    ec = CopyLibFiles();
    if (ec != EC_SUCCESS) {
        LOGINFO("Fail to copy library files when backup non data files, msg: %s", getErrmsg(ec));
        return ec;
    }

    if (clioptions.readOnlyStandbyCluster && IS_INCREMENTAL_BACKUP_TYPE()) {
        // backup DDL list
        setCurrentBackupFileType(DDL_FILE_TYPE);
        ec = CopyDDLList(PARENT_PROC_SLOTID);
        if (EC_SUCCESS != ec) {
            LOGINFO("Fail to backup DDL list, msg: %s", getErrmsg(ec));
            return ec;
        }
    }

    // Copy cluster_static_config & cluster_dynamic_config
    resetInstanceInfo();
    ec = copyClusterConfigFiles();
    if (ec != EC_SUCCESS) {
        LOGINFO("Fail to copy cluster configure files when backup non data files, msg: %s", getErrmsg(ec));
        return ec;
    }

    return ec;
}

STATIC DBFILE *CreateCvwbackupDbFile(const char *fullPath, const struct stat *st,
    size_t cvwbackupOffset, size_t cvwbackupStrLen)
{
    size_t pathLen = strlen(fullPath) + 1;
    DBFILE *file = (DBFILE *)MALLOC_ZERO(sizeof(DBFILE) + pathLen);
    if (file == NULL) {
        LOGERROR("Memory allocation failed for cvwbackup file %s", fullPath);
        return NULL;
    }

    file->mode = st->st_mode;
    file->size = st->st_size;
    file->lineNo = 0;
    file->currentFileList = NULL;
    file->linked = NULL;
    errno_t ret = strncpy_s(file->path, pathLen, fullPath, pathLen - 1);
    securec_check_c(ret, "\0", "\0");

    size_t afterLen = strlen(fullPath + cvwbackupOffset + cvwbackupStrLen);
    size_t destLen = cvwbackupOffset + afterLen + 1;
    char *destPath = (char *)MALLOC(destLen);
    if (destPath == NULL) {
        FREE(file);
        LOGERROR("Memory allocation failed for destPath");
        return NULL;
    }
    ret = snprintf_s(destPath, destLen, destLen - 1, "%.*s%s", (int)cvwbackupOffset,
        fullPath, fullPath + cvwbackupOffset + cvwbackupStrLen);
    securec_check_ss_c(ret, "", "");
    file->destPath = destPath;

    return file;
}

STATIC ERROR_CODE AppendCvwbackupFile(const char *fullPath, const struct stat *st,
    size_t cvwbackupOffset, size_t cvwbackupStrLen,
    ROACH_APPENDER_FILE *fileAppender, void *vMeta)
{
    DBFILE *file = CreateCvwbackupDbFile(fullPath, st, cvwbackupOffset, cvwbackupStrLen);
    if (file == NULL) {
        return EC_MEMALLOC_FAILURE;
    }

    LOGDEBUG("Append cvwbackup file: path=%s, destPath=%s, size=%zu",
        file->path, file->destPath, file->size);

    ERROR_CODE ec = preAppendFileToNetbackup(file, RCH_FILE, fileAppender, false, NULL, vMeta, INSTANCE_DN);
    dbFileFree(file);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to append cvwbackup file %s to rch", fullPath);
    }
    return ec;
}

STATIC ERROR_CODE ScanCvwbackupDir(const char *dirPath, size_t cvwbackupOffset, size_t cvwbackupStrLen,
    ROACH_APPENDER_FILE *fileAppender, void *vMeta)
{
    ERROR_CODE ec = EC_SUCCESS;
    DIR *dir = OPENDIR(dirPath);
    if (dir == NULL) {
        LOGERROR("Failed to open cvwbackup directory %s: %s", dirPath, gs_strerror(errno));
        return EC_OPENDIR_FAILED;
    }

    struct dirent *dirPtr = NULL;
    while ((dirPtr = READDIR(dir)) != NULL) {
        if (strcmp(dirPtr->d_name, ".") == 0 || strcmp(dirPtr->d_name, "..") == 0) {
            continue;
        }

        char fullPath[MAXPGPATH] = {0};
        errno_t ret = snprintf_s(fullPath, MAXPGPATH, MAXPGPATH - 1, "%s/%s", dirPath, dirPtr->d_name);
        securec_check_ss_c(ret, "", "");

        struct stat st = {0};
        if (LSTAT(fullPath, &st) != 0) {
            LOGWARNING("Failed to stat %s: %s", fullPath, gs_strerror(errno));
            continue;
        }

        if (S_ISDIR(st.st_mode)) {
            ec = ScanCvwbackupDir(fullPath, cvwbackupOffset, cvwbackupStrLen, fileAppender, vMeta);
            if (ec != EC_SUCCESS) {
                CLOSEDIR(dir);
                return ec;
            }
        } else if (S_ISREG(st.st_mode)) {
            ec = AppendCvwbackupFile(fullPath, &st, cvwbackupOffset, cvwbackupStrLen, fileAppender, vMeta);
            if (ec != EC_SUCCESS) {
                CLOSEDIR(dir);
                return ec;
            }
        }
    }

    CLOSEDIR(dir);
    return EC_SUCCESS;
}

/*
 * BuildKvstoreBaseDir
 *
 * Construct kvstore base directory path:
 * <localDataPath>/pg_tblspc/<cuObsTbsOid>/PG_9.2_201611171_<instName>/kvstore
 */
STATIC void BuildKvstoreBaseDir(char *buf, size_t bufSize,
    DATANODE_METADATA *dnMeta, uint32_t cuObsTbsOid)
{
    errno_t ret = snprintf_s(buf, bufSize, bufSize - 1, "%s/pg_tblspc/%u/%s_%s/%s",
        dnMeta->localDataPath, cuObsTbsOid, TABLESPACE_VERSION_DIRECTORY,
        dnMeta->instanceName, KV_STORE);
    securec_check_ss_c(ret, "", "");
}

/*
 * BuildBucketCvwbackupDir
 *
 * Construct per-bucket cvwbackup directory path:
 * <kvstoreBaseDir>/<bucketName>/cvwbackup
 */
STATIC void BuildBucketCvwbackupDir(char *buf, size_t bufSize,
    const char *kvstoreBaseDir, const char *bucketName)
{
    errno_t ret = snprintf_s(buf, bufSize, bufSize - 1, "%s/%s/%s",
        kvstoreBaseDir, bucketName, CVW_BACKUP_DIR);
    securec_check_ss_c(ret, "", "");
}

/*
 * PrepareAndCompressCvwbackup - Build local paths, create directory,
 * and compress cvwbackup dir to tar.gz.
 * On success, *localCompressedFile points to the compressed file path (caller owns).
 * On error, all resources are freed internally.
 */
STATIC ERROR_CODE PrepareAndCompressCvwbackup(const char *kvstoreBaseDir, const char *bucketName,
    DATANODE_METADATA *dnMeta, char **localCompressedFile)
{
    ERROR_CODE ec = EC_SUCCESS;
    char *metaBaseDir = NULL;
    char *localCompressDir = NULL;
    char cvwbackupDir[MAXPGPATH] = {0};

    ec = GetLocalMetalDir(&metaBaseDir, basename(globals->bkpKey));
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to get local metadata dir for DN %s", dnMeta->instanceName);
        goto END;
    }

    ec = getConcatenatedPath(ROACH_LOG_ERROR, &localCompressDir, CONCAT_THREE_ARGS,
        metaBaseDir, ROCKSDB_META_DIR, bucketName);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to construct local compress dir for DN %s bucket %s",
            dnMeta->instanceName, bucketName);
        goto END;
    }

    ec = getConcatenatedPath(ROACH_LOG_ERROR, localCompressedFile, CONCAT_TWO_ARGS,
        localCompressDir, ROCKSDB_META_TAR);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to construct local compressed file path for DN %s bucket %s",
            dnMeta->instanceName, bucketName);
        goto END;
    }

    BuildBucketCvwbackupDir(cvwbackupDir, MAXPGPATH, kvstoreBaseDir, bucketName);

    ec = createDirIfNotEmpty(localCompressDir);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to create compress dir %s for DN %s bucket %s",
            localCompressDir, dnMeta->instanceName, bucketName);
        goto END;
    }

    LOGINFO("Compress rocksdb metadata for DN %s bucket %s from %s to %s",
        dnMeta->instanceName, bucketName, cvwbackupDir, *localCompressedFile);
    ec = fineGrained::CompressFineMetaFile(cvwbackupDir, *localCompressedFile);
    if (ec != EC_SUCCESS) {
        LOGERROR("Compress rocksdb metadata failed for DN %s bucket %s, Error: %s",
            dnMeta->instanceName, bucketName, getErrmsg(ec));
        goto END;
    }

END:
    FREE(metaBaseDir);
    FREE(localCompressDir);
    if (ec != EC_SUCCESS) {
        FREE(*localCompressedFile);
        *localCompressedFile = NULL;
    }
    return ec;
}

/*
 * BackupOneBucketCvwbackup
 *
 * Compress one bucket's cvwbackup directory to tar.gz and upload to metadata path.
 * Local path: <metaBaseDir>/rocksdbMeta/<bucketName>/rocksdb.metadata.tar.gz
 * Media path: <metadataPrefix>/rocksdbMeta/<bucketName>/rocksdb.metadata.tar.gz
 */
STATIC ERROR_CODE BackupOneBucketCvwbackup(const char *kvstoreBaseDir, const char *bucketName,
    DATANODE_METADATA *dnMeta, media::StorageManager *dedicatedSmgr)
{
    ERROR_CODE ec = EC_SUCCESS;
    char *localCompressedFile = NULL;
    char *metadataPrefix = NULL;
    char *mediaRocksdbPath = NULL;

    /* Phase 1: Compress cvwbackup to local tar.gz */
    ec = PrepareAndCompressCvwbackup(kvstoreBaseDir, bucketName, dnMeta, &localCompressedFile);
    if (ec != EC_SUCCESS) {
        goto END;
    }

    /* Phase 2: Get metadata prefix path on backup media */
    ec = GetMetadataPrefixPath(&metadataPrefix);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to get metadata prefix path for DN %s", dnMeta->instanceName);
        goto END;
    }

    /* Construct media path: <metadataPrefix>/rocksdbMeta/<bucketName>/rocksdb.metadata.tar.gz */
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaRocksdbPath, CONCAT_FOUR_ARGS,
        metadataPrefix, ROCKSDB_META_DIR, bucketName, ROCKSDB_META_TAR);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to construct media path for DN %s bucket %s",
            dnMeta->instanceName, bucketName);
        goto END;
    }

    /* Upload to media using dedicated smgr to avoid race condition */
    LOGINFO("Upload rocksdb metadata for DN %s bucket %s to %s",
        dnMeta->instanceName, bucketName, mediaRocksdbPath);
    ec = fineGrained::WriteFileToMedia(mediaRocksdbPath, localCompressedFile, dedicatedSmgr);
    if (ec != EC_SUCCESS) {
        LOGERROR("Upload rocksdb metadata failed for DN %s bucket %s, Error: %s",
            dnMeta->instanceName, bucketName, getErrmsg(ec));
    }

END:
    if (localCompressedFile != NULL) {
        removeFile(localCompressedFile);
    }
    FREE(metadataPrefix);
    FREE(mediaRocksdbPath);
    FREE(localCompressedFile);
    return ec;
}

/*
 * ScanOneBucketCvwbackupToRch
 *
 * Scan one bucket's cvwbackup directory and write files to rch with path rewriting.
 * Removes /cvwbackup from path so restore places files under kvstore/<bucket_id>/.
 */
STATIC ERROR_CODE ScanOneBucketCvwbackupToRch(const char *kvstoreBaseDir, const char *bucketName,
    ROACH_APPENDER_FILE *fileAppender, DATANODE_METADATA *dnMeta)
{
    /* Construct cvwbackup source path */
    char cvwbackupSrcDir[MAXPGPATH] = {0};
    BuildBucketCvwbackupDir(cvwbackupSrcDir, MAXPGPATH, kvstoreBaseDir, bucketName);

    /* Pre-compute /cvwbackup offset for path rewriting */
    const char *cvwbackupStr = "/" CVW_BACKUP_DIR;
    size_t cvwbackupStrLen = strlen(cvwbackupStr);
    const char *found = strstr(cvwbackupSrcDir, cvwbackupStr);
    if (found == NULL) {
        LOGERROR("cvwbackup segment not found in path: %s", cvwbackupSrcDir);
        return EC_UNKNOWN_INTERNAL_ERROR;
    }
    size_t cvwbackupOffset = (size_t)(found - cvwbackupSrcDir);

    LOGINFO("Backup cvwbackup to rch for DN %s bucket %s from %s",
        dnMeta->instanceName, bucketName, cvwbackupSrcDir);
    return ScanCvwbackupDir(cvwbackupSrcDir, cvwbackupOffset, cvwbackupStrLen, fileAppender, dnMeta);
}

/*
 * CleanupOneBucketCvwbackup
 *
 * Remove one bucket's cvwbackup directory and all files under it.
 */
STATIC void CleanupOneBucketCvwbackup(const char *kvstoreBaseDir, const char *bucketName)
{
    char cvwbackupDir[MAXPGPATH] = {0};
    BuildBucketCvwbackupDir(cvwbackupDir, MAXPGPATH, kvstoreBaseDir, bucketName);

    struct stat st = {0};
    if (STAT(cvwbackupDir, &st) != 0 || !S_ISDIR(st.st_mode)) {
        return;
    }

    if (removeDirectory(cvwbackupDir, true, NULL, NULL) != EC_SUCCESS) {
        LOGWARNING("Failed to cleanup cvwbackup directory %s, manual cleanup may be needed",
            cvwbackupDir);
    }
}

/*
 * InitRchAppenderForDN
 *
 * Build netbackup path from dnMeta->localDataNBPath and initialize rch appender
 * for one DN. The appender is shared across all buckets of this DN.
 */
STATIC ERROR_CODE InitRchAppenderForDN(DATANODE_METADATA *dnMeta, int procSlotId,
    ROACH_APPENDER_FILE **fileAppender)
{
    ERROR_CODE ec = EC_SUCCESS;
    bool checkNetBackupPathFailed = false;
    char lstoreMetaNBPath[MAXPGPATH] = {0};
    errno_t rc = strncpy_s(lstoreMetaNBPath, MAXPGPATH, dnMeta->localDataNBPath,
                            strlen(dnMeta->localDataNBPath));
    securec_check_c(rc, "\0", "\0");
    char *lastSlash = strrchr(lstoreMetaNBPath, '/');
    if (lastSlash != NULL) {
        *(lastSlash + 1) = '\0';
        rc = strcat_s(lstoreMetaNBPath, MAXPGPATH, LSTORE_META_DIR);
        securec_check_c(rc, "\0", "\0");
    }
    char *netbackupPath = lstoreMetaNBPath;

    ec = checkDirPathInitXBSAFileAppender(fileAppender, &netbackupPath, BKP_FILE_TYPE_DATA,
        &checkNetBackupPathFailed, NULL, dnMeta->instanceName, procSlotId);
    if (checkNetBackupPathFailed) {
        LOGERROR("Failed to init rch appender for cvwbackup, DN %s", dnMeta->instanceName);
        FreeXbsaAppenderFile(fileAppender);
        return ec;
    }

    return EC_SUCCESS;
}

/*
 * ScanDnBucketsCvwbackupToRch
 *
 * Iterate bucket directories under kvstoreBaseDir, scan each bucket's cvwbackup
 * and write files to rch via fileAppender. Sets hasCvwbackup to true if at least
 * one valid cvwbackup directory is found.
 */
STATIC ERROR_CODE ScanDnBucketsCvwbackupToRch(const char *kvstoreBaseDir,
    DATANODE_METADATA *dnMeta, ROACH_APPENDER_FILE *fileAppender, bool *hasCvwbackup)
{
    ERROR_CODE ec = EC_SUCCESS;

    DIR *kvDir = OPENDIR(kvstoreBaseDir);
    if (kvDir == NULL) {
        LOGERROR("Failed to open kvstore directory %s: %s", kvstoreBaseDir, gs_strerror(errno));
        return EC_OPENDIR_FAILED;
    }

    struct dirent *bucketEntry = NULL;
    while ((bucketEntry = READDIR(kvDir)) != NULL) {
        if (strcmp(bucketEntry->d_name, ".") == 0 || strcmp(bucketEntry->d_name, "..") == 0) {
            continue;
        }

        char cvwbackupDir[MAXPGPATH] = {0};
        BuildBucketCvwbackupDir(cvwbackupDir, MAXPGPATH, kvstoreBaseDir, bucketEntry->d_name);

        struct stat bucketSt = {0};
        if (STAT(cvwbackupDir, &bucketSt) != 0 || !S_ISDIR(bucketSt.st_mode)) {
            continue;
        }
        *hasCvwbackup = true;

        ec = ScanOneBucketCvwbackupToRch(kvstoreBaseDir, bucketEntry->d_name, fileAppender, dnMeta);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to scan cvwbackup for DN %s bucket %s, Error: %s",
                dnMeta->instanceName, bucketEntry->d_name, getErrmsg(ec));
            CLOSEDIR(kvDir);
            return ec;
        }
    }
    CLOSEDIR(kvDir);

    return EC_SUCCESS;
}

STATIC ERROR_CODE BackupRocksdbFileToRchFiles(int procSlotId)
{
    ERROR_CODE ec = EC_SUCCESS;
    NODE_METADATA *meta = agentGlobals->nodeMetadata;
    uint32_t cuObsTbsOid = 0;

    ec = fineGrained::InitCuObsTbsOid();
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to get cu_obs_tbs OID for cvwbackup rch backup, Error: %s", getErrmsg(ec));
        return ec;
    }
    cuObsTbsOid = agentGlobals->cuObsTbsOid;

    for (uint32_t count = 0; count < meta->datanodeCount; count++) {
        if (!isInstanceAllotedForMyProc(count, agentGlobals->destShMeta->instDnInfo, agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }

        DATANODE_METADATA *dnMeta = &meta->datanodes[count];
        if (dnMeta == NULL || dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL || dnMeta->localDataNBPath == NULL) {
            continue;
        }

        char kvstoreBaseDir[MAXPGPATH] = {0};
        BuildKvstoreBaseDir(kvstoreBaseDir, MAXPGPATH, dnMeta, cuObsTbsOid);

        struct stat baseSt = {0};
        if (STAT(kvstoreBaseDir, &baseSt) != 0) {
            LOGINFO("kvstore path does not exist: %s, skip DN %s", kvstoreBaseDir, dnMeta->instanceName);
            continue;
        }

        ROACH_APPENDER_FILE *fileAppender = NULL;
        ec = InitRchAppenderForDN(dnMeta, procSlotId, &fileAppender);
        if (ec != EC_SUCCESS) {
            return ec;
        }

        bool hasCvwbackup = false;
        ec = ScanDnBucketsCvwbackupToRch(kvstoreBaseDir, dnMeta, fileAppender, &hasCvwbackup);
        if (ec != EC_SUCCESS) {
            endXbsaAppenderFile(&fileAppender, false);
            FreeXbsaAppenderFile(&fileAppender);
            return ec;
        }

        if (!hasCvwbackup) {
            LOGINFO("No cvwbackup found under kvstore for DN %s", dnMeta->instanceName);
        }

        ec = endXbsaAppenderFile(&fileAppender, true);
        FreeXbsaAppenderFile(&fileAppender);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to close rch appender for cvwbackup, DN %s", dnMeta->instanceName);
            return ec;
        }

        LOGINFO("cvwbackup files backed up to rch for DN %s", dnMeta->instanceName);
    }

    return EC_SUCCESS;
}

/*
 * BackupRocksdbFileToMetaData
 *
 * Iterate over bucket directories under kvstore/, for each bucket's cvwbackup:
 * compress to tar.gz, upload to OBS at rocksdbMeta/<bucket_id>/rocksdb.metadata.tar.gz.
 */
static ERROR_CODE BackupOneBucketTableSsts(const char *kvstoreBaseDir, const char *bucketName,
    DATANODE_METADATA *dnMeta, media::StorageManager *dedicatedSmgr)
{
    ERROR_CODE ec = EC_SUCCESS;
    char *metaBaseDir = NULL;
    char *localDir = NULL;
    char *localTar = NULL;
    char *metadataPrefix = NULL;
    char *mediaTar = NULL;
    char *mediaDir = NULL;
    char sourceDir[MAXPGPATH] = {0};
    char manifestPath[MAXPGPATH] = {0};
    struct stat st = {0};
    errno_t rc = snprintf_s(sourceDir, sizeof(sourceDir), sizeof(sourceDir) - 1,
        "%s/%s/%s/%s", kvstoreBaseDir, bucketName, TABLE_SST_BACKUP_DIR,
        basename(globals->bkpKey));
    securec_check_ss_c(rc, "", "");
    rc = snprintf_s(manifestPath, sizeof(manifestPath), sizeof(manifestPath) - 1,
        "%s/BACKUP_META", sourceDir);
    securec_check_ss_c(rc, "", "");
    if (STAT(manifestPath, &st) != 0 || !S_ISREG(st.st_mode)) {
        LOGERROR("Table SST backup is missing for DN %s bucket %s: %s",
            dnMeta->instanceName, bucketName, manifestPath);
        return EC_FILE_NOT_EXIST;
    }
    ec = GetLocalMetalDir(&metaBaseDir, basename(globals->bkpKey));
    if (ec != EC_SUCCESS) goto END;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &localDir, CONCAT_THREE_ARGS,
        metaBaseDir, TABLE_SST_META_DIR, bucketName);
    if (ec != EC_SUCCESS) goto END;
    ec = createDirIfNotEmpty(localDir);
    if (ec != EC_SUCCESS) goto END;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &localTar, CONCAT_TWO_ARGS,
        localDir, TABLE_SST_META_TAR);
    if (ec != EC_SUCCESS) goto END;
    ec = fineGrained::CompressFineMetaFile(sourceDir, localTar);
    if (ec != EC_SUCCESS) goto END;
    ec = GetMetadataPrefixPath(&metadataPrefix);
    if (ec != EC_SUCCESS) goto END;
    if (clioptions.mediaType == ROACH_MEDIA_TYPE_DISK) {
        ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaDir, CONCAT_THREE_ARGS,
            metadataPrefix, TABLE_SST_META_DIR, bucketName);
        if (ec != EC_SUCCESS) goto END;
        ec = createCompleteDir(mediaDir, S_IRWXU);
        if (ec == EC_DIR_ALREADY_EXISTS) ec = EC_SUCCESS;
        if (ec != EC_SUCCESS) goto END;
    }
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaTar, CONCAT_FOUR_ARGS,
        metadataPrefix, TABLE_SST_META_DIR, bucketName, TABLE_SST_META_TAR);
    if (ec != EC_SUCCESS) goto END;
    ec = fineGrained::WriteFileToMedia(mediaTar, localTar, dedicatedSmgr);
END:
    if (localTar != NULL) removeFile(localTar);
    FREE(mediaTar);
    FREE(mediaDir);
    FREE(metadataPrefix);
    FREE(localTar);
    FREE(localDir);
    FREE(metaBaseDir);
    return ec;
}

STATIC ERROR_CODE BackupDnKvstoreBuckets(const char *kvstoreBaseDir, DATANODE_METADATA *dnMeta,
    media::StorageManager *dedicatedSmgr)
{
    DIR *kvDir = OPENDIR(kvstoreBaseDir);
    if (kvDir == NULL) {
        LOGERROR("Failed to open kvstore directory %s: %s", kvstoreBaseDir, gs_strerror(errno));
        return EC_OPENDIR_FAILED;
    }

    struct dirent *bucketEntry = NULL;
    while ((bucketEntry = READDIR(kvDir)) != NULL) {
        if (strcmp(bucketEntry->d_name, ".") == 0 || strcmp(bucketEntry->d_name, "..") == 0) {
            continue;
        }

        char cvwbackupDir[MAXPGPATH] = {0};
        BuildBucketCvwbackupDir(cvwbackupDir, MAXPGPATH, kvstoreBaseDir, bucketEntry->d_name);

        struct stat st = {0};
        if (STAT(cvwbackupDir, &st) != 0 || !S_ISDIR(st.st_mode)) {
            continue;
        }

        ERROR_CODE ec = BackupOneBucketCvwbackup(kvstoreBaseDir, bucketEntry->d_name, dnMeta, dedicatedSmgr);
        if (ec != EC_SUCCESS) {
            CLOSEDIR(kvDir);
            return ec;
        }
    }

    CLOSEDIR(kvDir);
    return EC_SUCCESS;
}

static ERROR_CODE BackupDnTableSsts(const char *kvstoreBaseDir, DATANODE_METADATA *dnMeta,
    media::StorageManager *dedicatedSmgr)
{
    DIR *dir = OPENDIR(kvstoreBaseDir);
    if (dir == NULL) return EC_OPENDIR_FAILED;
    struct dirent *entry = NULL;
    while ((entry = READDIR(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
        char package[MAXPGPATH] = {0};
        char cvw[MAXPGPATH] = {0};
        errno_t rc = snprintf_s(package, sizeof(package), sizeof(package) - 1,
            "%s/%s/%s/%s/BACKUP_META", kvstoreBaseDir, entry->d_name,
            TABLE_SST_BACKUP_DIR, basename(globals->bkpKey));
        securec_check_ss_c(rc, "", "");
        BuildBucketCvwbackupDir(cvw, sizeof(cvw), kvstoreBaseDir, entry->d_name);
        struct stat packageStat = {0};
        struct stat cvwStat = {0};
        bool hasPackage = STAT(package, &packageStat) == 0 && S_ISREG(packageStat.st_mode);
        bool hasCvw = STAT(cvw, &cvwStat) == 0 && S_ISDIR(cvwStat.st_mode);
        bool numericBucket = entry->d_name[0] != '\0';
        for (const char *p = entry->d_name; numericBucket && *p != '\0'; ++p) {
            numericBucket = *p >= '0' && *p <= '9';
        }
        if (!hasPackage && !hasCvw && !numericBucket) continue;
        if (!hasPackage) {
            LOGERROR("Table SST package is missing for DN %s bucket %s",
                dnMeta->instanceName, entry->d_name);
            CLOSEDIR(dir);
            return EC_FILE_NOT_EXIST;
        }
        ERROR_CODE ec = BackupOneBucketTableSsts(kvstoreBaseDir, entry->d_name, dnMeta, dedicatedSmgr);
        if (ec != EC_SUCCESS) {
            CLOSEDIR(dir);
            return ec;
        }
    }
    CLOSEDIR(dir);
    return EC_SUCCESS;
}

ERROR_CODE BackupRocksdbFileToMetaData(int procSlotId, media::StorageManager *dedicatedSmgr)
{
    if (!clioptions.isPhyFineGrained) {
        return EC_SUCCESS;
    }

    ERROR_CODE ec = EC_SUCCESS;
    NODE_METADATA *meta = agentGlobals->nodeMetadata;
    uint32_t cuObsTbsOid = 0;

    ec = fineGrained::InitCuObsTbsOid();
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to get cu_obs_tbs OID for rocksdb backup, Error: %s", getErrmsg(ec));
        return ec;
    }
    cuObsTbsOid = agentGlobals->cuObsTbsOid;

    for (uint32_t count = 0; count < meta->datanodeCount; count++) {
        if (!isInstanceAllotedForMyProc(
                count, agentGlobals->destShMeta->instDnInfo, agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }

        DATANODE_METADATA *dnMeta = &meta->datanodes[count];
        if (dnMeta == NULL || dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL ||
            dnMeta->localDataNBPath == NULL) {
            continue;
        }

        char kvstoreBaseDir[MAXPGPATH] = {0};
        BuildKvstoreBaseDir(kvstoreBaseDir, MAXPGPATH, dnMeta, cuObsTbsOid);

        struct stat baseSt = {0};
        if (STAT(kvstoreBaseDir, &baseSt) != 0) {
            LOGINFO("kvstore path does not exist: %s, skip DN %s", kvstoreBaseDir, dnMeta->instanceName);
            continue;
        }

        ec = BackupDnKvstoreBuckets(kvstoreBaseDir, dnMeta, dedicatedSmgr);
        if (ec != EC_SUCCESS) {
            return ec;
        }
    }

    return EC_SUCCESS;
}

static ERROR_CODE LoadTableSstSnapshot(int procSlotId, CommitSeqNo &csn,
    TransactionId &xmin)
{
    ERROR_CODE ec = fineGrained::InitAgentGlobalsSmgr();
    if (ec != EC_SUCCESS) return ec;
    char *metaDir = NULL;
    char *localDir = NULL;
    char *localPath = NULL;
    char *prefix = NULL;
    char *mediaPath = NULL;
    char processDir[32] = {0};
    errno_t rc = snprintf_s(processDir, sizeof(processDir), sizeof(processDir) - 1,
                            "%d", procSlotId);
    securec_check_ss_c(rc, "", "");
    ec = GetLocalMetalDir(&metaDir, basename(globals->bkpKey));
    if (ec != EC_SUCCESS) goto END;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &localDir, CONCAT_THREE_ARGS,
        metaDir, "tableBackupSnapshot", processDir);
    if (ec != EC_SUCCESS) goto END;
    ec = createDirIfNotEmpty(localDir);
    if (ec != EC_SUCCESS) goto END;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &localPath, CONCAT_TWO_ARGS,
        localDir, "snapshot.info");
    if (ec != EC_SUCCESS) goto END;
    ec = GetMetadataPrefixPath(&prefix);
    if (ec != EC_SUCCESS) goto END;
    ec = getConcatenatedPath(ROACH_LOG_ERROR, &mediaPath, CONCAT_THREE_ARGS,
        prefix, TABLE_SST_META_DIR, "snapshot.info");
    if (ec != EC_SUCCESS) goto END;
    ec = fineGrained::ReadFileFromMedia(localPath, mediaPath);
    if (ec != EC_SUCCESS) goto END;
    ec = fineGrained::MetaSnapshot::GetBackupViewFromSnapshotInfo(localDir, csn, xmin);
END:
    if (localPath != NULL) removeFile(localPath);
    FREE(mediaPath);
    FREE(prefix);
    FREE(localPath);
    FREE(localDir);
    FREE(metaDir);
    return ec;
}

static ERROR_CODE ExportDnTableSsts(DATANODE_METADATA *dnMeta,
    CommitSeqNo csn, TransactionId xmin)
{
    GSCONN *conn = NULL;
    ERROR_CODE ec = CreateGaussConn(DEFAULT_DB_NAME, dnMeta->port, clioptions.userName,
                                     globals->hostName, NULL, &conn);
    if (ec != EC_SUCCESS) return ec;
    ec = GsExecuteWithRetry(conn, "SET statement_timeout = 0");
    if (ec == EC_SUCCESS) {
        GsCloseStmt(conn);
        char csnStr[32] = {0};
        char xminStr[32] = {0};
        errno_t rc = snprintf_s(csnStr, sizeof(csnStr), sizeof(csnStr) - 1,
                                "%lu", (unsigned long)csn);
        securec_check_ss_c(rc, "", "");
        rc = snprintf_s(xminStr, sizeof(xminStr), sizeof(xminStr) - 1,
                        "%lu", (unsigned long)xmin);
        securec_check_ss_c(rc, "", "");
        const char *params[] = {csnStr, xminStr, basename(globals->bkpKey)};
        ec = GsExecuteWithRetry(conn,
            "SELECT pg_catalog.pg_backup_table_ssts($1::bigint,$2::bigint,$3::text)", 3, params);
        if (ec == EC_SUCCESS && (conn->result == NULL || PQntuples(conn->result) != 1 ||
            PQgetisnull(conn->result, 0, 0) || strcmp(PQgetvalue(conn->result, 0, 0), "t") != 0)) {
            ec = EC_UNKNOWN_INTERNAL_ERROR;
        }
    }
    GsCloseStmt(conn);
    DestroyGaussConn(&conn);
    return ec;
}

static ERROR_CODE BackupTableSstsToMetadata(int procSlotId,
    media::StorageManager *dedicatedSmgr)
{
    ERROR_CODE ec = fineGrained::InitCuObsTbsOid();
    if (ec != EC_SUCCESS) return ec;
    NODE_METADATA *meta = agentGlobals->nodeMetadata;
    CommitSeqNo snapshotCsn = 0;
    TransactionId snapshotXmin = 0;
    bool snapshotLoaded = false;
    for (uint32_t i = 0; i < meta->datanodeCount; ++i) {
        int leadSlot = GetLeadSlotIdx(i);
        if (!isInstanceAllotedForMyProc(leadSlot, agentGlobals->destShMeta->instDnInfo,
                                       agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }
        DATANODE_METADATA *dnMeta = &meta->datanodes[i];
        if (dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL) {
            return EC_FG_METADATA_INVALID;
        }
        char kvstoreBaseDir[MAXPGPATH] = {0};
        BuildKvstoreBaseDir(kvstoreBaseDir, MAXPGPATH, dnMeta, agentGlobals->cuObsTbsOid);
        struct stat st = {0};
        if (STAT(kvstoreBaseDir, &st) != 0) {
            if (errno == ENOENT) continue;
            return EC_OPENDIR_FAILED;
        }
        if (!snapshotLoaded) {
            ec = LoadTableSstSnapshot(procSlotId, snapshotCsn, snapshotXmin);
            if (ec != EC_SUCCESS) return ec;
            snapshotLoaded = true;
        }
        ec = ExportDnTableSsts(dnMeta, snapshotCsn, snapshotXmin);
        if (ec != EC_SUCCESS) return ec;
        ec = BackupDnTableSsts(kvstoreBaseDir, dnMeta, dedicatedSmgr);
        if (ec != EC_SUCCESS) return ec;
    }
    return EC_SUCCESS;
}

static void CleanupTableSstPackages(int procSlotId)
{
    NODE_METADATA *meta = agentGlobals->nodeMetadata;
    for (uint32_t i = 0; i < meta->datanodeCount; ++i) {
        int leadSlot = GetLeadSlotIdx(i);
        if (!isInstanceAllotedForMyProc(leadSlot, agentGlobals->destShMeta->instDnInfo,
                                       agentGlobals->destShMeta->childProc[procSlotId])) continue;
        DATANODE_METADATA *dnMeta = &meta->datanodes[i];
        if (dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL) continue;
        char base[MAXPGPATH] = {0};
        BuildKvstoreBaseDir(base, sizeof(base), dnMeta, agentGlobals->cuObsTbsOid);
        DIR *dir = OPENDIR(base);
        if (dir == NULL) continue;
        struct dirent *entry = NULL;
        while ((entry = READDIR(dir)) != NULL) {
            if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
            char package[MAXPGPATH] = {0};
            char manifest[MAXPGPATH] = {0};
            errno_t rc = snprintf_s(package, sizeof(package), sizeof(package) - 1,
                "%s/%s/%s/%s", base, entry->d_name, TABLE_SST_BACKUP_DIR,
                basename(globals->bkpKey));
            securec_check_ss_c(rc, "", "");
            rc = snprintf_s(manifest, sizeof(manifest), sizeof(manifest) - 1,
                "%s/BACKUP_META", package);
            securec_check_ss_c(rc, "", "");
            struct stat st = {0};
            if (STAT(manifest, &st) == 0 && S_ISREG(st.st_mode) &&
                removeDirectory(package, true, NULL, NULL) != EC_SUCCESS) {
                LOGWARNING("Failed to clean table SST package %s", package);
            }
        }
        CLOSEDIR(dir);
    }
}

/*
 * CleanupTempRocksdbFiles
 *
 * Iterate over bucket directories under kvstore/, remove each bucket's cvwbackup.
 * Only cleans up DNs allotted to current process (multi-process parallel).
 */
STATIC void CleanupTempRocksdbFiles(int procSlotId)
{
    NODE_METADATA *meta = agentGlobals->nodeMetadata;
    uint32_t cuObsTbsOid = 0;

    if (fineGrained::InitCuObsTbsOid() != EC_SUCCESS) {
        LOGWARNING("Failed to get cu_obs_tbs OID for cvwbackup cleanup, skip");
        return;
    }
    cuObsTbsOid = agentGlobals->cuObsTbsOid;

    for (uint32_t count = 0; count < meta->datanodeCount; count++) {
        if (!isInstanceAllotedForMyProc(
                count, agentGlobals->destShMeta->instDnInfo, agentGlobals->destShMeta->childProc[procSlotId])) {
            continue;
        }

        DATANODE_METADATA *dnMeta = &meta->datanodes[count];
        if (dnMeta == NULL || dnMeta->localDataPath == NULL || dnMeta->instanceName == NULL) {
            continue;
        }

        char kvstoreBaseDir[MAXPGPATH] = {0};
        BuildKvstoreBaseDir(kvstoreBaseDir, MAXPGPATH, dnMeta, cuObsTbsOid);

        DIR *kvDir = OPENDIR(kvstoreBaseDir);
        if (kvDir == NULL) {
            LOGWARNING("Failed to open kvstore directory %s for cleanup, skip", kvstoreBaseDir);
            continue;
        }

        struct dirent *bucketEntry = NULL;
        while ((bucketEntry = READDIR(kvDir)) != NULL) {
            if (strcmp(bucketEntry->d_name, ".") == 0 || strcmp(bucketEntry->d_name, "..") == 0) {
                continue;
            }
            CleanupOneBucketCvwbackup(kvstoreBaseDir, bucketEntry->d_name);
        }
        CLOSEDIR(kvDir);
    }
}

/*
 * Backup meta-revert files for zero-copy backup.
 * Includes: bucket info file (master only), rocksdb files, cvwbackup rch files.
 * After all backups succeed, cleanup cvwbackup directories.
 */
ERROR_CODE BackupMetaRevertFiles(int procSlotId)
{
    ERROR_CODE ec = EC_SUCCESS;
    media::StorageManager *dedicatedSmgr = NULL;
    StorageConfig mediaConfigInfo;

    ec = InitStorageConfig(&mediaConfigInfo, agentGlobals->nodeMetadata->nodeHostName);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to init storage config for meta-revert backup");
        return ec;
    }
    dedicatedSmgr = media::CreateStorageManager(clioptions.mediaType, &mediaConfigInfo);
    if (dedicatedSmgr == NULL) {
        LOGERROR("Failed to create dedicated storage manager for meta-revert backup");
        DestroyStorageConfig(&mediaConfigInfo, agentGlobals->nodeMetadata->nodeHostName);
        return EC_SMGR_FAILED;
    }

    if (clioptions.bMaster) {
        LOGINFO("Generate bucket info file for zero-copy backup");
        ec = GenerateBucketInfoFile(dedicatedSmgr);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to generate bucket info file, Error: %s", getErrmsg(ec));
            goto END;
        }
    }

    LOGINFO("Backup rocksdb cvwbackup files for zero-copy backup");
    ec = BackupRocksdbFileToMetaData(procSlotId, dedicatedSmgr);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to backup rocksdb files, Error: %s", getErrmsg(ec));
        goto END;
    }

    if (clioptions.isPhyFineGrained) {
        ec = BackupTableSstsToMetadata(procSlotId, dedicatedSmgr);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to backup table SST packages, Error: %s", getErrmsg(ec));
            goto END;
        }
    }

    LOGINFO("Backup cvwbackup files to rch for zero-copy backup");
    ec = BackupRocksdbFileToRchFiles(procSlotId);
    if (ec != EC_SUCCESS) {
        LOGERROR("Failed to backup cvwbackup files to rch, Error: %s", getErrmsg(ec));
        goto END;
    }

    /* All backups succeeded, cleanup cvwbackup directories */
    if (clioptions.isPhyFineGrained) CleanupTableSstPackages(procSlotId);
    LOGINFO("Cleanup cvwbackup directories after successful backup");
    CleanupTempRocksdbFiles(procSlotId);

END:
    media::DeleteStorageManager(dedicatedSmgr, ec == EC_SUCCESS);
    dedicatedSmgr = NULL;
    DestroyStorageConfig(&mediaConfigInfo, agentGlobals->nodeMetadata->nodeHostName);

    return ec;
}

/*
 * Perform post data file copy
 * Copy XLOG files
 * Copy Server log files
 * Create agent info file
 * Create Metadata file
 */
ERROR_CODE performNonDataFileBackup(void)
{
    ERROR_CODE ec = EC_SUCCESS;

    /* Skip Non-Data File Backup in Pitr-xlog-backup */
    if (isResumeBkp() && clioptions.bIsPitrMode) {
        LOGINFO("Skip performNonDataFileBackup in Pitr Xlog backup");
        return EC_SUCCESS;
    }

    // PreOpsOtherFiles creates xlog file list for copyXLOGFiles below, must run for both local and DR backup
    LOGINFO("Creating file_list path before PreOpsOtherFiles.");
    ec = CreateFileListDir();
    if (ec != EC_SUCCESS) {
        return ec;
    }

    time_t preOpsStart = time(NULL);
    ec = PreOpsOtherFiles();
    if (ec != EC_SUCCESS) {
        LOGERROR("PreOpsOtherFiles failed, Error: %s", getErrmsg(ec));
        return ec;
    }
    LOGINFO("[PERF_PHASE] procId=%d phase=PRE_OPS_OTHER_FILES duration=%lds", PARENT_PROC_SLOTID, time(NULL) - preOpsStart);

    /*
     * as for resume backup, we do not care conf file in standby node .
     */
    // copy standby files
    if (clioptions.remoteMasterIp == NULL) {
        setCurrentBackupFileType(STANDBY_NONEDATA_FILE_TYPE);
        resetInstanceInfo();

        ec = copyStandByNonDataFiles();
        if (ec != EC_SUCCESS) {
            LOGINFO("Fail to copy standby configure files when backup non data files, msg: %s", getErrmsg(ec));
            return ec;
        }
    }

    // Copy xlog files
    LOGINFO("copyXLOGFiles in performNonDataFileBackup");
    setCurrentBackupFileType(XLOG_FILE_TYPE);
    ec = copyXLOGFiles(PARENT_PROC_SLOTID);
    if (ec != EC_SUCCESS) {
        LOGINFO("Fail to copyXLOGFiles when backup non data files, msg: %s", getErrmsg(ec));
        return ec;
    }

    /* Backup rocksdb cvwbackup files for zero-copy backup (each DN, CN not needed) */
    if (IS_META_REVERT()) {
        ec = BackupMetaRevertFiles(PARENT_PROC_SLOTID);
        if (ec != EC_SUCCESS) {
            LOGERROR("Failed to backup meta-revert files, Error: %s", getErrmsg(ec));
            return ec;
        }
    }

    initTaskInfo(NULL, PROGRESS_NON_DATA_START_STATE);

    ec = CopyNonDataFileBackup();
    if (ec != EC_SUCCESS) {
        return ec;
    }

    updateTaskInfo(0, NULL, PROGRESS_NON_DATA_DONE_STATE);

    return ec;
}

/*
 * performPostDataBackupParallely
 *
 * perform xlog & srvlog parallely
 * @param context
 * @return, error code
 */
ERROR_CODE performPostDataBackupParallely(THREAD_CONTEXT *context)
{
    ERROR_CODE ec = EC_SUCCESS;

    /* Resume all the processes */
    ec = updateAllChildProcState(PROC_START_NONDATA_COPYING);
    if (EC_SUCCESS != ec) {
        return ec;
    }

    if (clioptions.isDrFineGrained) {
        return ec;
    }

    ec = performPostDataBackup();
    if (EC_SUCCESS != ec) {
        return ec;
    }

    /*
     * inform to commit the transaction; wait for child process the exit
     * after that waitr for thread  to finish which can go parallel
     */
    setProcessState(PARENT_PROC_SLOTID, PROC_NONDATA_COPYING_DONE);

    /* Wait for all process to finish */
    ec = waitForAllProcState(PROC_NONDATA_COPYING_DONE, context);
    if (EC_SUCCESS != ec) {
        return ec;
    }

    return EC_SUCCESS;
}

STATIC ERROR_CODE MasterPerformBookkeepingInfo(ERROR_CODE ec)
{
    if (!clioptions.bMaster) {
        return EC_SUCCESS;
    }

    if (BACKUP == globals->operation) {
        if (clioptions.getRewindChanges && globals->remoteHostIp == NULL) {
            ERROR_CODE ret = presetupStbyClusterBackup(PARENT_PROC_SLOTID);
            RETURN_FOR_ERROR(ret);
        }
        if (NULL == globals->remoteHostIp) {
            ERROR_CODE ret = reCreateMasterMetaFileWithBkpStatus(ec, false);
            COND_LOGERROR_RETURN(ret, "Failed to recreate the %s file", ROACHMASTERUPDATEDMETAFILE);
            ret = reCreateMasterMetaFileWithBkpStatus(ec, true);
            COND_LOGERROR_RETURN(ret, "Failed to recreate the %s file", ROACHMASTERPRIORMETAFILE);
        } else {
            ERROR_CODE ret = reCreateMasterMetaFileWithBkpStatus(ec, true);
            COND_LOGERROR_RETURN(ret, "Failed to recreate the %s file", ROACHMASTERPRIORMETAFILE);
            ret = CreateRestoreMetaFile(ec, true);
            COND_LOGERROR_RETURN(ret, "Failed to create the %s file", ROACHMASTERUPDATEDMETAFILE);
        }
    } else if (VALIDATE == globals->operation) {
        ERROR_CODE ret = reCreateValidateMasterMetaFileWithBkpStatus(ec);
        COND_LOGERROR_RETURN(ret, "Failed to recreate the %s file", ROACHMASTERUPDATEDMETAFILE);
    }

    return EC_SUCCESS;
}

STATIC ERROR_CODE BackupPerformBookkeepingInfo(ERROR_CODE ec)
{
    if (BACKUP != globals->operation) {
        return EC_SUCCESS;
    }

    ERROR_CODE ret = flushMetaContents(globals->validateMeta, clioptions.metaDataPath, globals->bkpKey, globals->operation);
    COND_LOGERROR_RETURN(ret, "Flush metadata files failed");
    if (clioptions.getRewindChanges && globals->remoteHostIp == NULL) {
        ret = presetupStbyClusterBackup(PARENT_PROC_SLOTID);
        RETURN_FOR_ERROR(ret);
    }

    if (clioptions.bMaster) {
        /* validate.ini file not used */
        ret = copyMetadataFilestoStbyBkp();
        COND_LOGERROR_RETURN(ret,"Copying metadata files to standby cluster failed.");
    }

    if (clioptions.isDrFineGrained && !clioptions.skipFileList) {
        if (IS_BINLOG_FINE_DR) {
            ret = FineGrainedDR::CopyBinlogDataToStbyBkp();
            COND_LOGERROR_RETURN(ret, "Copying binlog data files to standby cluster failed.");
        } else {
            ret = FineGrainedDR::CopyCudescMetaFilesToStbyBkp();
            COND_LOGERROR_RETURN(ret, "Copying cudesc metadata files to standby cluster failed.");
        }

        ret = FineGrainedDR::CopyDumpFilesToStbyBkp();
        COND_LOGERROR_RETURN(ret, "Copying dump files to standby cluster failed.");
    }

    if (clioptions.isPhyFineGrained) {
        ret = fineGrained::PostPorcessTableMap();
        COND_LOGERROR_RETURN(ret, "PostPorcessTableMap failed");
    }

    return EC_SUCCESS;
}

/*
* * performBookkeepingInfo
* *
* * This function stores the necessary meta files
* * along with the backup in backup location (for
* * both NBU/DISK/EISOO)
*/
ERROR_CODE performBookkeepingInfo()
{
    TimeCostLog timeCostLog(__func__);
    ERROR_CODE ret = EC_SUCCESS;
    ERROR_CODE ec = agentGlobals->agentError;

    if (BACKUP == globals->operation || VALIDATE == globals->operation || DELETE == globals->operation) {
        if (clioptions.bIsPitrMode) {
            if (isResumeBkp()) {
                LOGINFO("No need to update backup ini in pitr resume mode when bookkeeping backup info.");
            } else {
                ret = updateAllBackupDetailsToBackupini(ec, globals->operation);
            }
        } else {
            ret = updateAllBackupDetailsToBackupini(ec, globals->operation);
        }
        COND_LOGERROR_RETURN(ret, "Updating Backup details to %s file failed", ROACH_All_BACKUPS_METADATA);
    }

    /**
     * In the binlog scenario, the 'startBackupSenderStbyThread' thread is not created.
     * Therefore, the 'presetupStbyClusterBackup' method is not invoked.
     * So, we need invoke this method to reload cluster info.
     */
    if (IS_BINLOG_FINE_DR) {
        ERROR_CODE ret = presetupStbyClusterBackup(PARENT_PROC_SLOTID);
        RETURN_FOR_ERROR(ret);
    }
    ret = MasterPerformBookkeepingInfo(ec);
    RETURN_FOR_ERROR(ret);
    timeCostLog.stepTimeCostLog("MasterPerformBookkeepingInfo");

    if (ROACH_MEDIA_TYPE_DISK == clioptions.mediaType && BACKUP == globals->operation && EC_SUCCESS == ec) {
        ret = mergeValidateFiles(globals->bkpKey);
        COND_LOGERROR_RETURN(ret, "Merging of validate.ini failed");

        ret = calcCRCfrMetaBackedFileList();
        COND_LOGERROR_RETURN(ret, "Failed to create the CRC for files [%s]", FN_ROACH_META_LIST_FILES);
    }

    ret = BackupPerformBookkeepingInfo(ec);
    RETURN_FOR_ERROR(ret);
    timeCostLog.stepTimeCostLog("BackupPerformBookkeepingInfo");

    return EC_SUCCESS;
}
