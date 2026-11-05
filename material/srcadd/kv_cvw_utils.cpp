/*-------------------------------------------------------------------------
 *
 * kv_cvw_utils.cpp
 *    Implementation of Cross-vw Scenario Functions in LSM Storage
 *
 * IDENTIFICATION
 *    Code/src/backend/access/kvstore/kv_cvw_utils.cpp
 *
 *-------------------------------------------------------------------------
 */

#include <mutex>
#include <memory>
#include <set>
#include <vector>

#include "rocksdb/utilities/table_backup.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/env.h"

#include "access/cstore/cstore_cudesc_scan.h"
#include "access/rocksdb/clsm.h"
#include "access/rocksdb/clsmelastic.h"
#include "access/rocksdb/kvstore/kv_cvw_utils.h"
#include "access/rocksdb/kvstore/kv_handle.h"
#include "access/rocksdb/kvstore/kv_meta_mgr.h"
#include "access/rocksdb/obsfilesystem/obs_file_system_utils.h"
#include "access/rocksdb/utils.h"
#include "catalog/pgxc_group.h"
#include "catalog/pgxc_group_subscription.h"
#include "distributed_framework/exec_remote.h"
#include "executor/cte/executor.h"
#include "common/gs_scope_guard.h"
#include "nodes/plannodes.h"
#include "optimizer/planner.h"
#include "pgstat_report.h"
#include "pgxc/groupmgr.h"
#include "pgxc/poolmgr.h"
#include "pgxc/pgxc.h"
#include "pgxc/pgxc_bucket_dispatcher.h"
#include "storage/lwlock.h"
#include "utils/atomic.h"
#include "utils/elog.h"
#include "access/gtm.h"
#include "access/transam.h"
#include "access/twophase.h"
#include "access/csnlog.h"
#include "storage/procarray_internal.h"
#include "utils/lsyscache.h"
#include "utils/pg_lsn.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"
#include "utils/metacache_partition.h"

THR_LOCAL bool g_enableLsmCvwDelayedRead = false;
THR_LOCAL bool g_enableLsmCvwFlushRead = true;

/* Records the last flush CSN at process level for pg_check_and_flush_lsm.
 * Shared across all sessions on this DN; updated on successful flush. */
pg_atomic_uint64 g_lastFlushCSN;

/*
 * Serialize concurrent CVW catchup get-meta and do-catchup phases on a DN.
 * Phase 1 (pg_cvw_kvstore_get_meta_from_obs) calls GetAllMetaFromObsAndWriteToLocal,
 * which does Utils::RemoveDir on the local KV path, deleting MANIFEST files.
 * Phase 2 (pg_cvw_kvstore_do_catchup) reads those MANIFEST files via
 * TryCatchUpWithPrimary -> MaybeSwitchManifest. Without serialization, one
 * session's RemoveDir races with another session's MANIFEST read, surfacing as
 * Status::TryAgain("primary may have switched to a new MANIFEST").
 */
static std::mutex g_cvwCatchupMutex;

/* Forward declarations for static functions used before definition */
static void CvwSetPgxcGroupSubUptoCsn(CommitSeqNo csn, Oid mygroup);
static bool CvwValidateOidvectorFormat(const char *str);

void SetCvwKVStoreNodeBucketInfo(DNKVStoreBucketInfo& info)
{
    errno_t rc = 0;
    char one_bucket_str[BUCKET_ITEM_LEN + 1] = {0};
    int bucketStrLen = info.vgroup_cf_count * BUCKET_ITEM_LEN;
    char *node_bucket_str = (char *)palloc0(bucketStrLen);
    uint32 j = 0;

    for (uint32 i = info.first_bucketno; i < info.vgroup_cf_count; i += info.node_total_count) {
        if (j > 0) {
            rc = snprintf_s(one_bucket_str, BUCKET_ITEM_LEN + 1, BUCKET_ITEM_LEN, ",%d", i);
        } else {
            rc = snprintf_s(one_bucket_str, BUCKET_ITEM_LEN + 1, BUCKET_ITEM_LEN, "%d", i);
        }
        securec_check_ss(rc, "", "");

        rc = strncat_s(node_bucket_str, bucketStrLen, one_bucket_str, BUCKET_ITEM_LEN);
        securec_check(rc, "\0", "\0");

        j++;
    }

    uint32 node_bucket_count = text_to_bktmap(cstring_to_text(node_bucket_str), info.node_bucket_map, info.vgroup_cf_count);
    info.node_bucket_count = node_bucket_count;

    pfree(node_bucket_str);
}

static cvw_kvstore_entry* CvwKVStoreFindVgroup(List* vgroup_list, uint64 vgroup_cf_start)
{
    ListCell *cur = NULL;
    cvw_kvstore_entry* res = NULL;

    foreach (cur, vgroup_list) {
        res = (cvw_kvstore_entry*)lfirst(cur);

        if (res->vgroup_cf_start == vgroup_cf_start) {
            return res;
        }
    }

    return NULL;
}

static List* CvwKVStoreAddVgroup(List* vgroup_list, uint64 vgroup_cf_start, uint32 vgroup_cf_count, CommitSeqNo csn)
{
    g_cvw_kvstore_dn_bucket_info_num++;
    AutoContextSwitch contextSwitcher(g_KVStoreContext);

    cvw_kvstore_entry *entry = (cvw_kvstore_entry *)palloc0(sizeof(cvw_kvstore_entry));
    entry->vgroup_cf_start = vgroup_cf_start;
    entry->vgroup_cf_count = vgroup_cf_count;
    entry->csn = csn;

    vgroup_list = lappend(vgroup_list, entry);

    return vgroup_list;
}

static List* CvwKVStoreDeleteVgroup(List* vgroup_list, uint64 vgroup_cf_start)
{
    cvw_kvstore_entry *entry = CvwKVStoreFindVgroup(vgroup_list, vgroup_cf_start);

    if (entry) {
        vgroup_list = list_delete_ptr(vgroup_list, entry);
        g_cvw_kvstore_dn_bucket_info_num--;
        pfree_ext(entry);
    }

    return vgroup_list;
}

void CvwKVStoreUpsertVgroup(uint64 vgroup_cf_start, uint32 vgroup_cf_count, CommitSeqNo csn)
{
    LWLockAcquire(KVSTORE_CVW_VGROUP_LOCK, LW_EXCLUSIVE);

    cvw_kvstore_entry *entry = CvwKVStoreFindVgroup(g_cvw_kvstore_vgroup_list, vgroup_cf_start);
    if (!entry) {
        g_cvw_kvstore_vgroup_list = CvwKVStoreAddVgroup(g_cvw_kvstore_vgroup_list, vgroup_cf_start, vgroup_cf_count, csn);
    } else {
        entry->csn = Max(csn, entry->csn);
    }

    LWLockRelease(KVSTORE_CVW_VGROUP_LOCK);
}

Datum pg_cvw_kvstore_add_vgroup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    /* vgroup info*/
    uint64 vgroup_cf_start = PG_GETARG_UINT64(0);
    uint32 vgroup_cf_count = PG_GETARG_UINT32(1);
    CommitSeqNo csn = PG_GETARG_UINT64(2);
    bool valid_paras = true;

    if (vgroup_cf_start == 0 || vgroup_cf_count == 0)
        valid_paras = false;

    if (!valid_paras) {
        ereport("GS_190205144", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
            "cvw kvstore set failed for invalid parameter:vgroupId = %lu, vgroup_cf_count = %u, csn = %lu", vgroup_cf_start,
            vgroup_cf_count, csn)));
    }

    CvwKVStoreUpsertVgroup(vgroup_cf_start, vgroup_cf_count, csn);

    /* obs meta */
    ObtainKvstoreMetaData();
    
    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_add_vgroup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name name = PG_GETARG_NAME(0);
    List *oid_list = NIL;
    ListCell *cur = NULL;

    if (IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    StringInfoData buf;
    initStringInfo(&buf);

    Oid target_group_oid = get_pgxc_groupoid(NameStr(*name), false);
    oid_list = PgxcGroupSubGetPublist(target_group_oid);

    foreach (cur, oid_list) {
        Oid source_group_oid = lfirst_oid(cur);
        uint64 vgroup_cf_start = 0;
        uint32 vgroup_cf_count = 0;
        PgxcGroupGetVGroupInfo(source_group_oid, vgroup_cf_start, vgroup_cf_count);

        resetStringInfo(&buf);
        appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_add_vgroup(%lu,%u,%lu)", vgroup_cf_start, vgroup_cf_count, InvalidCommitSeqNo);
        
        ExecNodes *execNodes =  getExecNodesByGroupOid(target_group_oid);
        ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL,
                                                                false, EXEC_ON_DATANODES, false, true);
        FreeParallelFunctionState(state);
        FreeExecNodes(&execNodes);
    }

    list_free(oid_list);
    pfree_ext(buf.data);

    PG_RETURN_BOOL(true);
}

static void CvwKVStoreRemoveVgroupMeta(const DNKVStoreBucketInfo &vgroupInfo)
{
    if (vgroupInfo.vgroup_cf_count == 0) {
        return;
    }

    uint32 firstBucketno = 0;
    uint32 nodeTotalCount = 0;
    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    firstBucketno = g_kvstore_dn_bucket_info[0].first_bucketno;
    nodeTotalCount = g_kvstore_dn_bucket_info[0].node_total_count;
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
    if (nodeTotalCount == 0) {
        return;
    }

    KVMetaMgr *kvMetaMgr = New(CurrentMemoryContext) KVMetaMgr(vgroupInfo.vgroup_cf_start, KVMetaUsage::KV_META_USAGE_CVW);
    bool obsPrepared = kvMetaMgr->PrepareObsEnv();
    if (!obsPrepared) {
        ereport("GS_190205257", LOG, (errmodule(MOD_KV_STORE),
            errmsg("cvw kvstore failed to get obs env during removing obs meta of vgroup %lu.", vgroupInfo.vgroup_cf_start)));
    }
    g_kvstore_rw_meta = true;
    auto rwMetaGuard = GS::MakeScopeGuard([&]() { g_kvstore_rw_meta = false; });

    AutoContextSwitch contextSwitcher(g_KVStoreContext);
    char *rootPath = GetKvPath();
    for (uint32 i = firstBucketno; i < vgroupInfo.vgroup_cf_count; i += nodeTotalCount) {
        string_mc dbPath;
        dbPath.assign(rootPath);
        dbPath.append("/");
        dbPath.append(std::to_string(vgroupInfo.vgroup_cf_start + i).c_str());
        if (!Utils::RemoveDir(dbPath)) {
            ereport("GS_190205258", LOG, (errmodule(MOD_KV_STORE),
                errmsg("remove local kvstore dir %s failed.", dbPath.c_str())));
        }
        if (obsPrepared) {
            (void)kvMetaMgr->CleanMetaOnObs(dbPath.c_str());
        }
    }
    pfree_ext(rootPath);
    DELETE_EX(kvMetaMgr);
}

Datum pg_cvw_kvstore_remove_vgroup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroup_cf_start = PG_GETARG_UINT64(0);

    if (vgroup_cf_start == 0) {
        ereport("GS_190205145", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
            "cvw kvstore reset failed for invalid parameter:vgroupId = %lu", vgroup_cf_start)));
    }

    DNKVStoreBucketInfo vgroupInfo;
    errno_t rc = memset_s(&vgroupInfo, sizeof(DNKVStoreBucketInfo), 0, sizeof(DNKVStoreBucketInfo));
    securec_check(rc, "\0", "\0");
    LWLockAcquire(KVSTORE_CVW_VGROUP_LOCK, LW_SHARED);
    cvw_kvstore_entry *vgroupEntry = CvwKVStoreFindVgroup(g_cvw_kvstore_vgroup_list, vgroup_cf_start);
    if (vgroupEntry != NULL) {
        vgroupInfo.vgroup_cf_start = vgroupEntry->vgroup_cf_start;
        vgroupInfo.vgroup_cf_count = vgroupEntry->vgroup_cf_count;
    }
    LWLockRelease(KVSTORE_CVW_VGROUP_LOCK);

    // g_cvw_kvstore_vgroup_list delete
    LWLockAcquire(KVSTORE_CVW_VGROUP_LOCK, LW_EXCLUSIVE);
    g_cvw_kvstore_vgroup_list = CvwKVStoreDeleteVgroup(g_cvw_kvstore_vgroup_list, vgroup_cf_start);
    LWLockRelease(KVSTORE_CVW_VGROUP_LOCK);

    // kvstore destroy
    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();
    kvStoreMgr->ShutDownKVStore(vgroup_cf_start);

    // clean local kvstore directories and obs metadata of the dropped vgroup
    CvwKVStoreRemoveVgroupMeta(vgroupInfo);

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_remove_vgroup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }
    
    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);

    uint64 src_vgroup_id = 0;
    uint32 dummy_count = 0;
    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);
    PgxcGroupGetVGroupInfo(source_oid, src_vgroup_id, dummy_count);

    Oid target_oid = get_pgxc_groupoid(NameStr(*target_name), false);
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_remove_vgroup(%lu)", src_vgroup_id);

    ExecNodes *execNodes =  getExecNodesByGroupOid(target_oid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL,
                                                            false, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    PG_RETURN_BOOL(true);
}

static bool CvwKVStoreWriteMetaToObs(uint64 vgroupId, const DNKVStoreBucketInfo &srcBucketInfo)
{
    KVMetaMgr *kvMetaMgr = New(CurrentMemoryContext) KVMetaMgr(vgroupId, KVMetaUsage::KV_META_USAGE_CVW);
    if (!kvMetaMgr->PrepareObsEnv()) {
        DELETE_EX(kvMetaMgr);
        ereport("GS_190205124", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore failed to get obs env during writing meta to obs.")));
    }

    for (uint32 i = 0; i < srcBucketInfo.node_bucket_count; i++) {
        uint2 srcBucketId = srcBucketInfo.node_bucket_map[i];
        kvMetaMgr->SetBucketIds(srcBucketId);
    }

    bool ret = kvMetaMgr->WriteAllMetaToObs();
    DELETE_EX(kvMetaMgr);
    return ret;
}

Datum pg_cvw_kvstore_write_meta_to_obs(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 srcVgroupId = PG_GETARG_UINT64(0);

    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    if (srcVgroupId != g_kvstore_dn_bucket_info[0].vgroup_cf_start) {
        LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
        ereport("GS_190205125", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore check validation for vgroup %lu failed.", srcVgroupId)));
    }

    DNKVStoreBucketInfo srcBucketInfo;
    errno_t rc1 = memset_s(&srcBucketInfo, sizeof(DNKVStoreBucketInfo), 0, sizeof(DNKVStoreBucketInfo));
    securec_check(rc1, "\0", "\0");
    srcBucketInfo = g_kvstore_dn_bucket_info[0];
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);

    g_kvstore_rw_meta = true;
    auto rwMetaGuard = GS::MakeScopeGuard([&]() { g_kvstore_rw_meta = false; });
    if (!CvwKVStoreWriteMetaToObs(srcVgroupId, srcBucketInfo)) {
        ereport("GS_190205126", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("cvw kvstore write metadata of vgroup %lu to obs failed.", srcVgroupId)));
    }

    ereport("GS_190205127", LOG, (errmodule(MOD_KV_STORE),
        errmsg("cvw kvstore write metadata of vgroup %lu to obs succeed.", srcVgroupId)));

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_write_meta_to_obs(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    char *srcNodeGroupName = PG_GETARG_CSTRING(0);
    Oid srcGroupOid = get_pgxc_groupoid(srcNodeGroupName, false);

    uint64 srcVgroupId = 0;
    uint32 srcVgroupBucketCount = 0;
    PgxcGroupGetVGroupInfo(srcGroupOid, srcVgroupId, srcVgroupBucketCount);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_cvw_kvstore_write_meta_to_obs(%lu)", srcVgroupId);
    ExecNodes *execNodes = NULL;
    execNodes = getExecNodesByGroupOid(srcGroupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);
    ereport("GS_190205128", LOG, (errmodule(MOD_KV_STORE), errmsg("nodegroup %s write metadata to obs succeed.", srcNodeGroupName)));
    PG_RETURN_BOOL(true);
}

static bool CvwKVStoreGetMetaFromObs(uint64 vgroupId, const DNKVStoreBucketInfo &srcBucketInfo)
{
    KVMetaMgr *kvMetaMgr = New(CurrentMemoryContext) (KVMetaMgr)(vgroupId, KVMetaUsage::KV_META_USAGE_CVW);
    if (!kvMetaMgr->PrepareObsEnv()) {
        DELETE_EX(kvMetaMgr);
        ereport("GS_190205129", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore failed to get obs env during getting meta from obs.")));
    }

    for (uint32 i = 0; i < srcBucketInfo.node_bucket_count; i++) {
        uint2 srcBucketId = srcBucketInfo.node_bucket_map[i];
        kvMetaMgr->SetBucketIds(srcBucketId);
    }

    bool ret = kvMetaMgr->GetAllMetaFromObs();
    DELETE_EX(kvMetaMgr);
    return ret;
}

Datum pg_cvw_kvstore_get_meta_from_obs(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }
    
    std::lock_guard<std::mutex> cvwCatchupLock(g_cvwCatchupMutex);
    uint64 srcVgroupId = PG_GETARG_UINT64(0), dstVgroupId = PG_GETARG_UINT64(1);

    /* copy the local bucket info under its own lock; only cheap in-memory copy */
    uint32 firstBucketno = 0, nodeTotalCount = 0;
    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    if (dstVgroupId != g_kvstore_dn_bucket_info[0].vgroup_cf_start) {
        LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
        ereport("GS_190205130", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore check validation for vgroup %lu failed.", dstVgroupId)));
    }
    firstBucketno = g_kvstore_dn_bucket_info[0].first_bucketno;
    nodeTotalCount = g_kvstore_dn_bucket_info[0].node_total_count;
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);

    // traverse g_cvw_kvstore_vgroup_list
    ListCell *lc = nullptr;
    cvw_kvstore_entry *vgroupEntry;
    uint64 vgroupCfStart = 0;
    uint32 vgroupCfCount = 0;
    bool found = false;

    LWLockAcquire(KVSTORE_CVW_VGROUP_LOCK, LW_SHARED);
    foreach (lc, g_cvw_kvstore_vgroup_list) {
        vgroupEntry = (cvw_kvstore_entry *)lfirst(lc);
        if (vgroupEntry->vgroup_cf_start == srcVgroupId) {
            vgroupCfStart = vgroupEntry->vgroup_cf_start;
            vgroupCfCount = vgroupEntry->vgroup_cf_count;
            found = true;
            break;
        }
    }
    LWLockRelease(KVSTORE_CVW_VGROUP_LOCK);

    if (!found) {
        /* keep the original silent behavior when the vgroup is not subscribed */
        PG_RETURN_BOOL(true);
    }

    DNKVStoreBucketInfo info;
    errno_t rc1 = memset_s(&info, sizeof(DNKVStoreBucketInfo), 0, sizeof(DNKVStoreBucketInfo));
    securec_check(rc1, "\0", "\0");
    info.first_bucketno = firstBucketno;
    info.node_total_count = nodeTotalCount;
    info.vgroup_cf_start = vgroupCfStart;
    info.vgroup_cf_count = vgroupCfCount;
    SetCvwKVStoreNodeBucketInfo(info);

    g_kvstore_rw_meta = true;
    auto rwMetaGuard = GS::MakeScopeGuard([&]() { g_kvstore_rw_meta = false; });
    if (!CvwKVStoreGetMetaFromObs(srcVgroupId, info)) {
        ereport("GS_190205119", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore get metadata of vgroup %lu from obs failed.", srcVgroupId)));
    }
    ereport("GS_190205120", LOG, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore get metadata of vgroup %lu from obs succeed.", srcVgroupId)));

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_readvw_aysnc(PG_FUNCTION_ARGS)
{
    if (!ENABLE_LSM_CVW_SHARE_READ || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }
    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);
    CheckCvwNameValidation(source_name, target_name);

    Datum res1 = DirectFunctionCall2(pgxc_cvw_kvstore_get_meta_from_obs, CStringGetDatum(NameStr(*source_name)), CStringGetDatum(NameStr(*target_name)));
    CommandCounterIncrement();
    Datum res2 = DirectFunctionCall2(pgxc_cvw_kvstore_do_catchup, CStringGetDatum(NameStr(*source_name)), CStringGetDatum(NameStr(*target_name)));
    bool ret = DatumGetBool(res1) && DatumGetBool(res2);
    PG_RETURN_BOOL(ret);
}

/*
 * pg_cvw_writevw_async
 *    DN-side worker: perform checkpoint and write metadata to OBS.
 *    Updates g_lastFlushCSN on success.
 *    vgroupId is resolved from the local bucket info on DN.
 *
 * Args: none.
 */
Datum pg_cvw_writevw_async(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    /* Ensure bucket info is initialized before accessing array */
    if (GET_KVSTORE_DN_BUCKET_NUM() < 1) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroupId = g_kvstore_dn_bucket_info[0].vgroup_cf_start;
    if (vgroupId == InvalidVgroupId) {
        ereport("GS_190205235", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("pg_cvw_writevw_async, invalid vgroupId %lu.", vgroupId)));
    }

    LWLockAcquire(KvStoreFlushLock, LW_EXCLUSIVE);
    PushActiveSnapshot(GetTransactionSnapshot());
    Snapshot snapshot = GetActiveSnapshot();
    CommitSeqNo currentCsn = snapshot->snapshotcsn;

    Datum res1 = DirectFunctionCall1(kvstore_checkpoint, vgroupId);
    if (!DatumGetBool(res1)) {
        PopActiveSnapshot();
        LWLockRelease(KvStoreFlushLock);
        ereport("GS_190205229", ERROR, (errmodule(MOD_KV_STORE), errmsg("kvstore checkpoint failed.")));
    }

    CommandCounterIncrement();
    Datum res2 = DirectFunctionCall1(pg_cvw_kvstore_write_meta_to_obs, vgroupId);
    if (!DatumGetBool(res2)) {
        PopActiveSnapshot();
        LWLockRelease(KvStoreFlushLock);
        ereport("GS_190205230", ERROR, (errmodule(MOD_KV_STORE), errmsg("write meta to obs failed.")));
    }

    pg_atomic_write_u64(&g_lastFlushCSN, currentCsn);
    PopActiveSnapshot();
    LWLockRelease(KvStoreFlushLock);

    ereport("GS_190205232", LOG, (errmodule(MOD_KV_STORE), errmsg("Auto LSM Flush completed, the FlushCSN is %lu", currentCsn)));

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_writevw_aysnc(PG_FUNCTION_ARGS)
{
    if (!ENABLE_LSM_CVW_SHARE_READ || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }
    Name source_name = PG_GETARG_NAME(0);
    if (!ng_is_valid_group_name(NameStr(*source_name))) {
        ereport("GS_190205163", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore: source vw group name is not valid.")));
    }

    char *nodeGroupName = NameStr(*source_name);
    Oid groupOid = get_pgxc_groupoid(nodeGroupName, false);

    TimestampTz startTime = GetCurrentTimestamp();
    PushActiveSnapshot(GetTransactionSnapshot());
    Snapshot snapshot = GetActiveSnapshot();

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_cvw_writevw_async()");
    ExecNodes *execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    CommitSeqNo ckpt_csn = snapshot->snapshotcsn;
    TransactionId snap_xmin = snapshot->xmin;
    TransactionId snap_xmax = snapshot->xmax;
    PopActiveSnapshot();
    int ckpt_duration = ComputeTimeStamp(startTime);

    ereport("GS_190205109", LOG, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG),
        errmsg("cvw kvstore nodegroup %s do checkpoint succeed. checkpoint time: %d, snap: (csn %lu, xmin %lu, xmax %lu)",
        nodeGroupName, ckpt_duration, ckpt_csn, snap_xmin, snap_xmax)));

    CvwSetPgxcGroupSubUptoCsn(ckpt_csn, groupOid);

    ereport("GS_190205128", LOG, (errmodule(MOD_KV_STORE), errmsg("nodegroup %s write metadata to obs succeed.", nodeGroupName)));

    PG_RETURN_BOOL(true);
}


/*
 * CvwValidateOidvectorFormat
 *    Validate that a string contains only digits and spaces (oidvector format).
 *    Returns true if valid, false otherwise.
 */
static bool
CvwValidateOidvectorFormat(const char *str)
{
    if (str == NULL || *str == '\0') {
        return false;
    }

    /* Limit oidvector string length to prevent abuse */
    const int maxLen = 8192;
    int len = 0;
    while (*str != '\0') {
        if (!isdigit((unsigned char)*str) && *str != ' ') {
            return false;
        }
        str++;
        if (++len > maxLen) {
            return false;
        }
    }

    return true;
}

/*
 * DataChangeAfterLastFlush
 *    Check if any relation has changes after the last flush CSN.
 *    Iterates through relOids/parentOids pairs and fetches the last
 *    commit CSN for each. Returns true if any CSN exceeds lastFlushCSN.
 *
 * Args: relOids (oidvector), parentOids (oidvector), lastFlushCSN (CommitSeqNo).
 *       The two oidvectors must have equal length (paired by index).
 */
static bool DataChangeAfterLastFlush(oidvector *relOids, oidvector *parentOids, CommitSeqNo lastFlushCSN)
{
    /* The two oidvectors must have the same length (paired by index) */
    if (relOids->dim1 != parentOids->dim1) {
        ereport("GS_190205234", ERROR,
            (errmodule(MOD_KV_STORE), errmsg("child and parent oidvector length mismatch")));
    }

    for (int i = 0; i < relOids->dim1; i++) {
        CommitSeqNo csn = PgStatFetchLastCommitCSN(relOids->values[i], parentOids->values[i]);
        if (csn == InvalidCommitSeqNo) {
            continue;  /* no commit record for this table */
        }

        if (csn > lastFlushCSN) {
            return true;
        }
    }

    return false;
}


/*
 * pg_check_and_flush_lsm
 *    DN-side worker: iterate rel/parent oid pairs, fetch lastCommitCSN via
 *    PgStatFetchLastCommitCSN; if any lastCommitCSN exceeds the process-level
 *    g_lastFlushCSN, stop iteration and invoke kvstore_checkpoint.  Returns 1
 *    if a flush was performed, 0 otherwise.
 *
 * Args: relOids (oidvector), parentOids (oidvector).
 *       The two oidvectors are paired by index and must have equal length.
 *       vgroupId is resolved on DN from the triggering relation's locator info.
 */
Datum pg_check_and_flush_lsm(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE || g_dn_kvstore_obs_tbs_meta == NULL) {
        PG_RETURN_INT64(0);
    }

    /* Ensure bucket info is initialized before accessing array */
    if (GET_KVSTORE_DN_BUCKET_NUM() < 1) {
        PG_RETURN_INT64(0);
    }

    oidvector *relOids = (oidvector *)PG_GETARG_POINTER(0);
    oidvector *parentOids = (oidvector *)PG_GETARG_POINTER(1);

    CommitSeqNo lastFlushCSN = pg_atomic_read_u64(&g_lastFlushCSN);

    if (lastFlushCSN == InvalidCommitSeqNo || DataChangeAfterLastFlush(relOids, parentOids, lastFlushCSN)) {
        LWLockAcquire(KvStoreFlushLock, LW_EXCLUSIVE);
        CommitSeqNo currentFlushCSN = pg_atomic_read_u64(&g_lastFlushCSN);
        AssertEreport(((currentFlushCSN >= lastFlushCSN) || currentFlushCSN == 0), MOD_KV_STORE, 
            "current flush csn %lu should not be lower than last flush csn %lu", currentFlushCSN, lastFlushCSN);

        if (currentFlushCSN == InvalidCommitSeqNo || (currentFlushCSN == lastFlushCSN) || 
            DataChangeAfterLastFlush(relOids, parentOids, currentFlushCSN)) {
            PushActiveSnapshot(GetTransactionSnapshot());
            Snapshot snapshot = GetActiveSnapshot();
            CommitSeqNo currentCsn = snapshot->snapshotcsn;

            AssertEreport(currentCsn > lastFlushCSN, MOD_KV_STORE, "current csn %lu must be greater than last flush csn %lu",
                        currentCsn, lastFlushCSN);

            Datum ret = DirectFunctionCall1(kvstore_checkpoint, g_kvstore_dn_bucket_info[0].vgroup_cf_start);
            if (!DatumGetBool(ret)) {
                PopActiveSnapshot();
                LWLockRelease(KvStoreFlushLock);
                ereport("GS_190205229", ERROR, (errmodule(MOD_KV_STORE), errmsg("kvstore checkpoint failed.")));
            }

            CommandCounterIncrement();
            ret = DirectFunctionCall1(pg_cvw_kvstore_write_meta_to_obs, g_kvstore_dn_bucket_info[0].vgroup_cf_start);
            if (!DatumGetBool(ret)) {
                PopActiveSnapshot();
                LWLockRelease(KvStoreFlushLock);
                ereport("GS_190205230", ERROR, (errmodule(MOD_KV_STORE), errmsg("write meta to obs failed.")));
            }

            pg_atomic_write_u64(&g_lastFlushCSN, currentCsn);
            PopActiveSnapshot();
            LWLockRelease(KvStoreFlushLock);
            ereport("GS_190205233", LOG, (errmodule(MOD_KV_STORE), errmsg("LSM Flush completed, the FlushCSN is %lu", currentCsn)));

            PG_RETURN_INT64(1);
        }
        LWLockRelease(KvStoreFlushLock);
    }
    PG_RETURN_INT64(0);
}

/*
 * pgxc_check_and_flush_lsm
 *    CN-side entry point: dispatch pg_check_and_flush_lsm to the DNs of the
 *    specified VW, sum the per-DN 0/1 results, and return the count of DNs
 *    that performed a flush.
 *
 * Args: vwName (cstring), relOids (text, space-separated oid list),
 *       parentOids (text, space-separated oid list).
 */
Datum pgxc_check_and_flush_lsm(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_INT64(0);
    }

    char *vwName = PG_GETARG_CSTRING(0);
    Oid sourceGroupOid = get_pgxc_groupoid(vwName, false);
    Oid myGroup = PgxcGetComputeGroupOrUserGroup();
    /* if user can CVW read and exist subscription to source group */
    if (!PgxcGroupSubExist(sourceGroupOid, myGroup)) { 
        ereport("GS_102202793", ERROR, (errcode(ERRCODE_INVALID_OPERATION),
                errmsg("pgxc_check_and_flush_lsm failed: subscription(%u, %u) does not exist", sourceGroupOid, myGroup)));
    }
    /* Get text arguments directly, no oidvector-to-text conversion needed */
    char *relOids = text_to_cstring(PG_GETARG_TEXT_PP(1));
    char *parentOids = text_to_cstring(PG_GETARG_TEXT_PP(2));

    /* Validate input format: only digits and spaces allowed (oidvector format) */
    if (!CvwValidateOidvectorFormat(relOids) || !CvwValidateOidvectorFormat(parentOids)) {
        ereport("GS_190205231", ERROR,
            (errmodule(MOD_KV_STORE), errmsg("invalid oidvector format")));
    }

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfoString(&buf, "select pg_check_and_flush_lsm('");
    appendStringInfoString(&buf, relOids);
    appendStringInfoString(&buf, "'::oidvector, '");
    appendStringInfoString(&buf, parentOids);
    appendStringInfoString(&buf, "'::oidvector)");

    ExecNodes *execNodes = getExecNodesByGroupOid(sourceGroupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, StrategyFuncSum, true, EXEC_ON_DATANODES);

    int64 sum = state->result;
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);
    pfree_ext(parentOids);
    pfree_ext(relOids);
    PG_RETURN_INT64(sum);
}

/*
 * pg_reset_flush_csn
 *    DN-side entry point: reset g_lastFlushCSN to InvalidCommitSeqNo.
 *    Called when catchup fails after retries, to allow next query to trigger flush again.
 */
Datum pg_reset_flush_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    pg_atomic_write_u64(&g_lastFlushCSN, InvalidCommitSeqNo);
    PG_RETURN_BOOL(true);
}

/*
 * pgxc_reset_flush_csn
 *    CN-side entry point: dispatch pg_reset_flush_csn to the DNs of the
 *    specified VW to reset their g_lastFlushCSN.
 *
 * Args: vwName (cstring).
 */
Datum pgxc_reset_flush_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    char *vwName = PG_GETARG_CSTRING(0);
    Oid groupOid = get_pgxc_groupoid(vwName, false);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfoString(&buf, "select pg_reset_flush_csn()");

    ExecNodes *execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, false, EXEC_ON_DATANODES);

    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);
    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_set_query_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);
    CommitSeqNo csn = PG_GETARG_UINT64(2);

    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);
    Oid target_oid = get_pgxc_groupoid(NameStr(*target_name), false);
    List *oid_list = NIL;
    ListCell *cur = NULL;

    oid_list = PgxcGroupSubGetSublist(source_oid);
    foreach (cur, oid_list) {
        Oid oid = lfirst_oid(cur);

        if (oid == target_oid) {
            PgxcGroupSubSetQueryCsn(source_oid, target_oid, csn, false, 0);
            ereport("GS_190205106", DEBUG1, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG), errmsg("PGXC Group (%s, %s): set group_upto_csn %lu", NameStr(*source_name), NameStr(*target_name), csn)));
        }
    }

    list_free(oid_list);
    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_get_meta_from_obs(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    char *srcNodeGroupName = PG_GETARG_CSTRING(0);
    char *dstNodeGroupName = PG_GETARG_CSTRING(1);

    Oid srcGroupOid = get_pgxc_groupoid(srcNodeGroupName, false);
    Oid dstGroupOid = get_pgxc_groupoid(dstNodeGroupName, false);

    uint64 srcVgroupId = 0;
    uint64 dstVgroupId = 0;
    uint32 dstVgroupBucketCount = 0;
    PgxcGroupGetVGroupInfo(dstGroupOid, dstVgroupId, dstVgroupBucketCount);
    uint32 srcVgroupBucketCount = 0;
    PgxcGroupGetVGroupInfo(srcGroupOid, srcVgroupId, srcVgroupBucketCount);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_cvw_kvstore_get_meta_from_obs(%lu, %lu)", srcVgroupId, dstVgroupId);
    ExecNodes *execNodes = NULL;
    execNodes = getExecNodesByGroupOid(dstGroupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);
    ereport("GS_190205095", LOG, (errmodule(MOD_KV_STORE), errmsg("nodegroup %s get metadata of nodegroup %s from obs succeed.", dstNodeGroupName, srcNodeGroupName)));

    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_set_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name groupName = PG_GETARG_NAME(0);
    CommitSeqNo csn = PG_GETARG_UINT64(1);

    Oid groupOid = get_pgxc_groupoid(NameStr(*groupName), false);
    if (!OidIsValid(groupOid)) {
        ereport("GS_190205097", ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("PGXC Group %s: group not defined", NameStr(*groupName))));
        PG_RETURN_BOOL(false);
    }

    // pgxc_group
    CommitSeqNo ckpt_csn = PgxcGroupGetCkptCSN(groupOid);
    if (csn < ckpt_csn)
        ereport("GS_190205098", ERROR, (errmodule(MOD_KV_STORE), errmsg("PGXC Group %s: new csn < old csn", NameStr(*groupName))));

    PgxcGroupSetCkptCSN(groupOid, csn);
    ereport("GS_190205099", DEBUG1, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG), errmsg("PGXC Group %s: set group_ckpt_csn %lu", NameStr(*groupName), csn)));

    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_set_duration(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name groupName = PG_GETARG_NAME(0);
    int duration = PG_GETARG_INT64(1);

    Oid groupOid = get_pgxc_groupoid(NameStr(*groupName), false);
    if (!OidIsValid(groupOid)) {
        ereport("GS_190205102", ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("PGXC Group %s: group not defined", NameStr(*groupName))));
        PG_RETURN_VOID();
    }
    PgxcGroupSetCkptDuration(groupOid, duration);
    ereport("GS_190205103", DEBUG1, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG), errmsg("PGXC Group %s: checkpoint time %d milliseconds", NameStr(*groupName), duration)));

    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_set_upto_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine) {
        PG_RETURN_BOOL(false);
    }

    Name source_name = PG_GETARG_NAME(0);
    CommitSeqNo csn = PG_GETARG_UINT64(1);

    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);

    if (!OidIsValid(source_oid)) {
        PgxcGroupSubSetUpToCsn(InvalidOid, InvalidOid, csn, false);
        ereport("GS_190220018", DEBUG1, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG), errmsg("PGXC Group (0, 0): set group_upto_csn %lu", csn)));
        PG_RETURN_BOOL(true);
    }

    List *oid_list = PgxcGroupSubGetSublist(source_oid);
    ListCell *cur = NULL;
    foreach (cur, oid_list) {
        Oid target_oid = lfirst_oid(cur);
        char *target_name = get_pgxc_groupname(target_oid);

        PgxcGroupSubSetUpToCsn(source_oid, target_oid, csn, false);
        ereport("GS_190205106", DEBUG1, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG), errmsg("PGXC Group (%s, %s): set group_upto_csn %lu", NameStr(*source_name), target_name, csn)));
        
        pfree_ext(target_name);
    }

    list_free(oid_list);
    PG_RETURN_BOOL(true);
}

static void SetBackupDelayPgxcGroupSubUptoCsn(CommitSeqNo csn)
{
    StringInfoData buf;
    initStringInfo(&buf);

    DirectFunctionCall2(pg_cvw_kvstore_set_upto_csn, Datum(0), csn);

    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_set_upto_csn('', %lu)", csn);
    ParallelFunctionState *state =
            RemoteFunctionResultHandler(buf.data, NULL, NULL, false, EXEC_ON_ALL_NODES, false, false);
    FreeParallelFunctionState(state);

    pfree_ext(buf.data);
}

static void CvwSetPgxcGroupSubUptoCsn(CommitSeqNo csn, Oid mygroup)
{
    StringInfoData buf;
    initStringInfo(&buf);

    char *quoteGroupName = NULL;
    if (OidIsValid(mygroup)) {
        char *groupName = get_pgxc_groupname(mygroup);
        if (groupName == NULL) {
            ereport("GS_190205121", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("PGXC Group not found by group oid %u", mygroup)));
        }
        quoteGroupName = EscapeSingleQuote(groupName);
        pfree(groupName);
    } else {
        return SetBackupDelayPgxcGroupSubUptoCsn(csn);
    }

    DirectFunctionCall2(pg_cvw_kvstore_set_upto_csn, CStringGetDatum(quoteGroupName), csn);
    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_set_upto_csn('%s',%lu)", quoteGroupName, csn);

    ExecNodes *execNodes = (ExecNodes *)makeNode(ExecNodes);
    execNodes->baselocatortype = LOCATOR_TYPE_RROBIN;
    execNodes->accesstype = RELATION_ACCESS_READ;
    execNodes->primarynodelist = NIL;
    execNodes->en_expr = NULL;
    execNodes->en_relid = InvalidOid;
    execNodes->nodeList = GetAllCoordNodes(true);

    ParallelFunctionState *state =
        RemoteFunctionResultHandler(buf.data, execNodes, NULL, false, EXEC_ON_COORDS, false, false);
    FreeParallelFunctionState(state);
    pfree(quoteGroupName);
    pfree_ext(buf.data);
}

static void CollectPreparedXids(TransactionId **xidsOut, int *validCntOut)
{
    *xidsOut = NULL;
    *validCntOut = 0;
    LWLockAcquire(TwoPhaseStateLock, LW_SHARED);
    int numPrep = TwoPhaseState->numPrepXacts;
    if (numPrep > 0) {
        TransactionId *xids = (TransactionId *)palloc(numPrep * sizeof(TransactionId));
        int validCnt = 0;
        for (int i = 0; i < numPrep; i++) {
            GlobalTransaction gxact = TwoPhaseState->prepXacts[i];
            /* skip entries that are not fully valid (preparing or finishing) */
            if (!gxact->valid) {
                continue;
            }
            if (TransactionIdIsValid(gxact->xid)) {
                xids[validCnt++] = gxact->xid;
            }
        }
        *xidsOut = xids;
        *validCntOut = validCnt;
    }
    LWLockRelease(TwoPhaseStateLock);
}

Datum pg_cvw_kvstore_wait_prepared_by_csn(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(true);
    }

    CommitSeqNo barrierCsn = (CommitSeqNo)PG_GETARG_INT64(0);
    TimestampTz waitStart = GetCurrentTimestamp();
    TransactionId *xids = NULL;
    int validCnt = 0;
    CollectPreparedXids(&xids, &validCnt);

    while (true) {
        bool needWait = false;
        TransactionId waitXid = InvalidTransactionId;

        for (int i = 0; i < validCnt; i++) {
            if (!TransactionIdIsValid(xids[i])) {
                continue;
            }
            CommitSeqNo csn = CSNLogGetCommitSeqNo(xids[i]);
            if (!COMMITSEQNO_IS_COMMITTING(csn)) {
                xids[i] = InvalidTransactionId;
                continue;
            }
            if (GET_COMMITSEQNO(csn) > barrierCsn) {
                /* prepared after the barrier: not ours to wait for */
                xids[i] = InvalidTransactionId;
                continue;
            }
            needWait = true;
            waitXid = xids[i];
            break;
        }

        if (!needWait) {
            break;
        }

        int elapsedMs = ComputeTimeStamp(waitStart);
        if (elapsedMs >= KVSTORE_CKPT_WAIT_TIMEOUT) {
            ereport("GS_190200393", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                errmsg("cvw kvstore wait prepared by csn timeout after %d ms, barrier_csn=%lu, wait_xid=%lu. "
                       "This is expected, please retry later: a prepared transaction committed before the "
                       "barrier is still COMMIT IN PROGRESS, and the checkpoint cannot flush csnlog before "
                       "it resolves.",
                    KVSTORE_CKPT_WAIT_TIMEOUT, barrierCsn, waitXid)));
        }

        CHECK_FOR_INTERRUPTS();
        pg_usleep(KVSTORE_CKPT_WAIT_POLL_INTERVAL * 1000);
    }

    if (xids != NULL) {
        pfree(xids);
    }

    PG_RETURN_BOOL(true);
}

static void CvwWaitForPreparedTransactionsOnDns(Oid groupOid, CommitSeqNo barrierCsn)
{
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_cvw_kvstore_wait_prepared_by_csn(%lu)", barrierCsn);

    ExecNodes *execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(
        buf.data, execNodes, NULL, true, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);
}

static void CvwKvstoreDoCheckpointForGroup(Oid groupOid, const char *nodeGroupName, Snapshot snapshot)
{
    TimestampTz startTime = GetCurrentTimestamp();

    /* Wait for cross-bucket 2PC prepared transactions to finish before checkpoint,
     * so that csnlog state on DN memory is up-to-date before CheckPointCSNLOG
     * flushes it to OBS segment files. Without this ordering, a prepared txn whose
     * COMMIT PREPARED was processed by the GTM before the barrier (commit CSN <=
     * barrierCsn) but not yet delivered to the DN would have its csnlog entry
     * flushed as COMMIT_INPROGRESS on OBS. The read VW then reads COMMIT_INPROGRESS
     * and treats it as not visible (secondary cannot resolve via GTM), causing
     * committed data to be invisible to the read VW until the next checkpoint. */
    CvwWaitForPreparedTransactionsOnDns(groupOid, snapshot->snapshotcsn);

    /* After all prepared transactions with commit CSN <= barrierCsn have completed,
     * flush csnlog (now containing real commit CSNs) and memtable to SST. */
    uint64 vgroupId = 0;
    uint32 vgroupBucketCount = 0;
    PgxcGroupGetVGroupInfo(groupOid, vgroupId, vgroupBucketCount);
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select kvstore_checkpoint(%lu)", vgroupId);
    ExecNodes *execNodes = NULL;
    execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    int ckpt_duration = ComputeTimeStamp(startTime);

    ereport("GS_190205109", LOG, (errmodule(MOD_KV_STORE), errcode(ERRCODE_DEBUG),
        errmsg("cvw kvstore nodegroup %s do checkpoint succeed. checkpoint time: %d, snap: (csn %lu, xmin %lu, xmax %lu)", nodeGroupName, ckpt_duration,
        snapshot->snapshotcsn, snapshot->xmin, snapshot->xmax)));
}

Datum pgxc_cvw_kvstore_do_checkpoint(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    /* Use a barrier snapshot from GTM so the published CSN is globally consistent */
    GTM_Snapshot gtmSnapshot = GetBarrierSnapshotFromGtm();
    SnapshotData barrierSnapshotData;
    MemoryContext oldContext = MemoryContextSwitchTo(TopTransactionContext);
    ProcessSnapshotFromGTMInGtmMode(&barrierSnapshotData, gtmSnapshot);
    MemoryContextSwitchTo(oldContext);
    Snapshot snapshot = &barrierSnapshotData;
    PushActiveSnapshot(snapshot);

    char *nodeGroupName = PG_GETARG_CSTRING(0);
    if (nodeGroupName == NULL) {
        List *groupOids = GetKindNodeGroupOidList(PGXC_GROUPKIND_LCGROUP);
        ListCell *lc = NULL;
        foreach (lc, groupOids) {
            Oid groupOid = lfirst_oid(lc);
            char *nodeGroupName = get_pgxc_groupname(groupOid);
            CvwKvstoreDoCheckpointForGroup(groupOid, nodeGroupName, snapshot);
            pfree(nodeGroupName);
        }
        list_free(groupOids);
        CvwSetPgxcGroupSubUptoCsn(snapshot->snapshotcsn, InvalidOid);
    } else {
        Oid groupOid = get_pgxc_groupoid(nodeGroupName, false);
        CvwKvstoreDoCheckpointForGroup(groupOid, nodeGroupName, snapshot);
    }

    PopActiveSnapshot();
    PG_RETURN_UINT64(true);
}

static bool CvwKVStoreBuildStartInfo(uint64 vgroup_cf_start, DNKVStoreBucketInfo &info)
{
    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    uint32 firstBucketno = g_kvstore_dn_bucket_info[0].first_bucketno;
    uint32 nodeTotalCount = g_kvstore_dn_bucket_info[0].node_total_count;
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);

    uint64 vgroupCfStart = 0;
    uint32 vgroupCfCount = 0;
    bool found = false;

    LWLockAcquire(KVSTORE_CVW_VGROUP_LOCK, LW_SHARED);
    cvw_kvstore_entry *vgroupEntry = CvwKVStoreFindVgroup(g_cvw_kvstore_vgroup_list, vgroup_cf_start);
    if (vgroupEntry != NULL) {
        vgroupCfStart = vgroupEntry->vgroup_cf_start;
        vgroupCfCount = vgroupEntry->vgroup_cf_count;
        found = true;
    }
    LWLockRelease(KVSTORE_CVW_VGROUP_LOCK);

    if (!found) {
        return false;
    }

    errno_t rc1 = memset_s(&info, sizeof(DNKVStoreBucketInfo), 0, sizeof(DNKVStoreBucketInfo));
    securec_check(rc1, "\0", "\0");
    info.first_bucketno = firstBucketno;
    info.node_total_count = nodeTotalCount;
    info.vgroup_cf_start = vgroupCfStart;
    info.vgroup_cf_count = vgroupCfCount;
    SetCvwKVStoreNodeBucketInfo(info);

    return true;
}

Datum pg_cvw_kvstore_startup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroup_cf_start = PG_GETARG_UINT64(0);

    if (vgroup_cf_start == 0) {
        ereport("GS_190205146", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
            "cvw kvstore startup failed for invalid parameter:vgroupId = %lu", vgroup_cf_start)));
    }

    KVStartOption startOption;
    startOption.isSecondaryDB = true;
    ObsOptions *obs_options = GetKVStoreObsOption();
    if (obs_options) {
        AutoContextSwitch contextSwitcher(g_KVStoreContext);
        startOption.obs_options = copyObsOptions(obs_options);
    }

    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();

    DNKVStoreBucketInfo info;
    if (!CvwKVStoreBuildStartInfo(vgroup_cf_start, info)) {
        ereport("GS_190220030", ERROR, (errmodule(MOD_KV_STORE), errmsg("start up cvw kvstore failed: vgroup %lu not subscribed.", vgroup_cf_start)));
    }

    if (!InitStartOption(startOption, info)) {
        ereport("GS_190205111", ERROR, (errmodule(MOD_KV_STORE), errmsg("start up cvw kvstore failed.")));
    }

    kvStoreMgr->SetParallelState(CAN_PARALLEL);

    bool ret = kvStoreMgr->StartSingleKVStore(startOption);
    if (!ret) {
        ereport("GS_190205165", ERROR, (errmodule(MOD_KV_STORE), errmsg("start up cvw kvstore failed for vgroup %lu.", info.vgroup_cf_start)));
    } else {
        ereport("GS_190205161", LOG, (errmodule(MOD_KV_STORE), errmsg("start up cvw kvstore success for vgroup %lu.", info.vgroup_cf_start)));
    }

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_startup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);

    uint64 src_vgroup_id = 0;
    uint32 dummy_count = 0;
    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);
    PgxcGroupGetVGroupInfo(source_oid, src_vgroup_id, dummy_count);

    Oid target_oid = get_pgxc_groupoid(NameStr(*target_name), false);
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_startup(%lu)", src_vgroup_id);

    ExecNodes *execNodes =  getExecNodesByGroupOid(target_oid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL,
                                                            false, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_shutdown(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroup_cf_start = PG_GETARG_UINT64(0);

    if (vgroup_cf_start == 0) {
        ereport("GS_190205147", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
            "cvw kvstore shutdown failed for invalid parameter:vgroupId = %lu", vgroup_cf_start)));
    }

    // kvstore destroy
    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();
    kvStoreMgr->ShutDownKVStore(vgroup_cf_start);

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_shutdown(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);

    uint64 src_vgroup_id = 0;
    uint32 dummy_count = 0;
    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);
    PgxcGroupGetVGroupInfo(source_oid, src_vgroup_id, dummy_count);

    Oid target_oid = get_pgxc_groupoid(NameStr(*target_name), false);
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_shutdown(%lu)", src_vgroup_id);

    ExecNodes *execNodes =  getExecNodesByGroupOid(target_oid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL,
                                                            false, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    PG_RETURN_BOOL(true);
}

Datum pg_cvw_kvstore_do_catchup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    std::lock_guard<std::mutex> cvwCatchupLock(g_cvwCatchupMutex);

    uint64 vgroup_cf_start = PG_GETARG_UINT64(0);

    if (vgroup_cf_start == 0) {
        ereport("GS_190205148", ERROR, (errmodule(MOD_KV_STORE), errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
            "cvw kvstore find vgroup failed for invalid parameter:vgroupId = %lu", vgroup_cf_start)));
    }

    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();
    bool ret = kvStoreMgr->DoCatchUp4Secondary(vgroup_cf_start);
    if (!ret) {
        ereport("GS_190205149", ERROR, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore do catch up failed for vgroupId = %lu", vgroup_cf_start)));
    } else {
        ereport("GS_190205150", LOG, (errmodule(MOD_KV_STORE), errmsg("cvw kvstore do catch up success for vgroupId = %lu", vgroup_cf_start)));
    }

    PG_RETURN_BOOL(true);
}

Datum pgxc_cvw_kvstore_do_catchup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    Name source_name = PG_GETARG_NAME(0);
    Name target_name = PG_GETARG_NAME(1);

    uint64 src_vgroup_id = 0;
    uint32 dummy_count = 0;
    Oid source_oid = get_pgxc_groupoid(NameStr(*source_name), false);
    PgxcGroupGetVGroupInfo(source_oid, src_vgroup_id, dummy_count);

    Oid target_oid = get_pgxc_groupoid(NameStr(*target_name), false);
    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select count(1) from pg_cvw_kvstore_do_catchup(%lu)", src_vgroup_id);

    ExecNodes *execNodes =  getExecNodesByGroupOid(target_oid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL,
                                                            false, EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    PG_RETURN_BOOL(true);
}

static bool TableSstBackupKeyIsSafe(const char *key)
{
    if (key == nullptr || *key == '\0') {
        return false;
    }
    for (const unsigned char *p = reinterpret_cast<const unsigned char *>(key); *p; ++p) {
        if (!((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
              (*p >= '0' && *p <= '9') || *p == '_' || *p == '-' || *p == '.')) {
            return false;
        }
    }
    return strcmp(key, ".") != 0 && strcmp(key, "..") != 0;
}

static rocksdb::Status BackupTableSstsOnDN(const char *backupKey,
    rocksdb::CommitSequenceNumber snapshotCsn, rocksdb::Xid xmin)
{
    KVStoreManager *manager = KVStoreManager::GetInstance();
    if (manager == nullptr) return rocksdb::Status::InvalidArgument("KVStore manager is unavailable");
    std::vector<uint64> vgroups;
    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    int groupCount = GET_KVSTORE_DN_BUCKET_NUM();
    for (int i = 0; i < groupCount; ++i) {
        uint64 vgroup = g_kvstore_dn_bucket_info[i].vgroup_cf_start;
        vgroups.push_back(vgroup);
    }
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
    if (vgroups.empty()) return rocksdb::Status::OK();
    std::set<std::string> exportedPaths;
    Oid tblSpcOid = GetKvstoreTablespaceOid();
    for (uint64 vgroup : vgroups) {
        KVStore *store = manager->GetKVStore(vgroup, tblSpcOid);
        if (store == nullptr || !store->IsRunning()) {
            return rocksdb::Status::InvalidArgument("source KVStore is not running");
        }
        vector_mc<KVDBInfo *> dbInfos;
        store->GetDBInfos(-1, dbInfos, NORMAL_KV);
        store->GetDBInfos(-1, dbInfos, SRC_GROUP_KV);
        for (KVDBInfo *info : dbInfos) {
            if (info == nullptr || info->db == nullptr || info->isSecondaryDB) {
                return rocksdb::Status::InvalidArgument("invalid source KVDB");
            }
            if (!exportedPaths.insert(info->db->GetName()).second) continue;
            auto *txnDb = dynamic_cast<rocksdb::TransactionDB *>(info->db);
            if (txnDb == nullptr) {
                return rocksdb::Status::InvalidArgument("source KVDB is not a transaction DB");
            }
            rocksdb::GaussdbBackupColumnFamilies cfs{
                store->GetCFHandle<KVType::KV_CUDESC>(info->dbID),
                store->GetCFHandle<KVType::KV_DELTA>(info->dbID)};
            rocksdb::TableBackupOptions options;
            options.backup_root = info->db->GetName() + "/table_backup";
            options.backup_id = backupKey;
            options.backup_env = rocksdb::Env::Default();
            rocksdb::GaussdbTableBackupContext context{snapshotCsn, xmin};
            rocksdb::TableBackupResult result;
            const std::string finalDir = options.backup_root + "/" + options.backup_id;
            rocksdb::Status s = options.backup_env->FileExists(finalDir);
            if (s.ok()) {
                s = rocksdb::TableBackupEngine::VerifyColumnFamilyBackup(
                    txnDb, cfs, finalDir, options.backup_id, context, options.backup_env);
            } else if (s.IsNotFound()) {
                s = rocksdb::TableBackupEngine::Backup(txnDb, cfs, options, context, &result);
            }
            if (!s.ok()) {
                return s;
            }
        }
    }
    return rocksdb::Status::OK();
}

Datum pg_backup_table_ssts(PG_FUNCTION_ARGS)
{
    if (!IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }
    if (!g_enableLSMEngine) {
        PG_RETURN_BOOL(true);
    }
    uint64 csn = PG_GETARG_UINT64(0);
    uint64 xmin = PG_GETARG_UINT64(1);
    char *key = text_to_cstring(PG_GETARG_TEXT_PP(2));
    if (csn == 0 || xmin == 0 || !TableSstBackupKeyIsSafe(key)) {
        pfree(key);
        ereport("GS_190205296", ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid table SST backup snapshot or key")));
    }
    char *error = nullptr;
    {
        rocksdb::Status status = BackupTableSstsOnDN(key, csn, xmin);
        if (!status.ok()) {
            error = pstrdup(status.ToString().c_str());
        }
    }
    pfree(key);
    if (error != nullptr) {
        ereport("GS_190205297", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("table SST backup failed: %s", error)));
    }
    PG_RETURN_BOOL(true);
}

/* CN dispatch: start up restore KVStore on nodegroup DNs */
Datum pgxc_restore_kvstore_start_up(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroupId = PG_GETARG_UINT64(0);
    Oid groupOid = PgxcGroupGetGroupOidByVgroupId(vgroupId);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_restore_kvstore_start_up(%lu)", vgroupId);

    ExecNodes *execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true,
                                                                EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    ereport("GS_190205242", LOG, (errmodule(MOD_KV_STORE),
        errmsg("dispatched restore kvstore startup to vgroupId %lu", vgroupId)));
    PG_RETURN_BOOL(true);
}

/* CN dispatch: shutdown restore KVStore on all DNs */
Datum pgxc_shutdown_restore_kvstore(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_shutdown_restore_kvstore()");

    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, NULL, NULL, true,
                                                                EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    pfree(buf.data);

    ereport("GS_190205243", LOG, (errmodule(MOD_KV_STORE),
        errmsg("dispatched restore kvstore shutdown to all DNs")));
    PG_RETURN_BOOL(true);
}

/* CN dispatch: migrate KV data from backup to main KVStore */
Datum pgxc_restore_kv_from_backup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_COORDINATOR) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroupId = PG_GETARG_UINT64(0);
    uint32 backupRelfilenode = PG_GETARG_UINT32(1);
    uint32 newRelfilenode = PG_GETARG_UINT32(2);
    uint64 csn = PG_GETARG_UINT64(3);
    uint32 kvType = PG_GETARG_UINT32(4);

    Oid groupOid = PgxcGroupGetGroupOidByVgroupId(vgroupId);

    StringInfoData buf;
    initStringInfo(&buf);
    appendStringInfo(&buf, "select pg_restore_kv_from_backup(%lu, %u, %u, %lu, %u)",
                     vgroupId, (unsigned int)backupRelfilenode, (unsigned int)newRelfilenode, csn, kvType);

    ExecNodes *execNodes = getExecNodesByGroupOid(groupOid);
    ParallelFunctionState *state = RemoteFunctionResultHandler(buf.data, execNodes, NULL, true,
                                                                EXEC_ON_DATANODES, false, true);
    FreeParallelFunctionState(state);
    FreeExecNodes(&execNodes);
    pfree(buf.data);

    ereport("GS_190205244", LOG, (errmodule(MOD_KV_STORE),
        errmsg("dispatched restore kv from backup: vgroup=%lu, backupRel=%u, newRel=%u, csn=%lu, kvType=%u",
               vgroupId, backupRelfilenode, newRelfilenode, csn, kvType)));
    PG_RETURN_BOOL(true);
}

/* DN execution: start up restore KVStore */
Datum pg_restore_kvstore_start_up(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroupId = PG_GETARG_UINT64(0);

    /* Start the restore KVStore (secondary, read-only) */
    DNKVStoreBucketInfo bucketInfo;
    errno_t rc = memset_s(&bucketInfo, sizeof(DNKVStoreBucketInfo), 0, sizeof(DNKVStoreBucketInfo));
    securec_check(rc, "\0", "\0");

    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    bool vgroupMatch = false;
    int matchedIdx = 0;
    int bucketInfoNum = GET_KVSTORE_DN_BUCKET_NUM();
    for (int i = 0; i < bucketInfoNum; i++) {
        if (g_kvstore_dn_bucket_info[i].vgroup_cf_start == vgroupId) {
            vgroupMatch = true;
            matchedIdx = i;
            break;
        }
    }
    if (!vgroupMatch) {
        LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
        ereport("GS_190205245", LOG, (errmodule(MOD_KV_STORE),
            errmsg("vgroupId %lu does not belong to this DN, skipping restore kvstore startup", vgroupId)));
        PG_RETURN_BOOL(true);
    }
    bucketInfo = g_kvstore_dn_bucket_info[matchedIdx];
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);

    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();
    KVStore *restoreKV = kvStoreMgr->StartRestoreKVStore(bucketInfo);
    if (restoreKV == nullptr) {
        ereport("GS_190205246", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("failed to start restore KVStore for vgroupId %lu", vgroupId)));
        PG_RETURN_BOOL(false);
    }

    ereport("GS_190205247", LOG, (errmodule(MOD_KV_STORE),
        errmsg("restore KVStore started on DN for vgroupId %lu", vgroupId)));
    PG_RETURN_BOOL(true);
}

/* DN execution: shutdown restore KVStore */
Datum pg_shutdown_restore_kvstore(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    /* Shutdown the restore KVStore */
    KVStoreManager::GetInstance()->ShutdownRestoreKVStore();

    ereport("GS_190205248", LOG, (errmodule(MOD_KV_STORE),
        errmsg("restore KVStore shut down on DN")));
    PG_RETURN_BOOL(true);
}

/* DN execution: migrate KV data from backup (restore KVStore) to main KVStore */
static inline void PackOidBE(Oid val, char *buf)
{
    buf[0] = (val >> 24) & 0xFF;
    buf[1] = (val >> 16) & 0xFF;
    buf[2] = (val >> 8) & 0xFF;
    buf[3] = val & 0xFF;
}

/*
 * RewriteKeyPrefix
 * KV key prefix is 8 bytes: dbNode(4,BE) + relNode(4,BE), packed by
 * IndexMetaBinpacker::Pack. We keep bytes 0-3 (dbNode) from the old key
 * and replace bytes 4-7 (relNode) with newRelfilenode in big-endian.
 */
static char *RewriteKeyPrefix(const char *oldKey, size_t keyLen,
                              uint32 newRelfilenode, size_t *newKeyLen)
{
    if (keyLen < sizeof(Oid) * 2) {
        return NULL;
    }

    char *newKey = (char *)palloc0(keyLen);
    errno_t rc = memcpy_s(newKey, keyLen, oldKey, sizeof(Oid));
    securec_check(rc, "\0", "\0");
    PackOidBE(newRelfilenode, newKey + sizeof(Oid));

    if (keyLen > sizeof(Oid) * 2) {
        rc = memcpy_s(newKey + sizeof(Oid) * 2, keyLen - sizeof(Oid) * 2,
                      oldKey + sizeof(Oid) * 2, keyLen - sizeof(Oid) * 2);
        securec_check(rc, "\0", "\0");
    }

    *newKeyLen = keyLen;
    return newKey;
}

/*
 * Iterate cursor from restore KV, rewrite key prefix, and put each entry into main KVStore.
 */
static ErrorCode MigrateKVEntries(KVStore *mainKV, rocksdb::ColumnFamilyHandle *mainCf,
    KVDBTxnInfo *writeTxnInfo, CursorImpl *cursor, uint32 newRelfilenode, uint64_t *migratedCount)
{
    KVBuf keyBuf(CurrentMemoryContext);
    KVBuf valueBuf(CurrentMemoryContext);
    *migratedCount = 0;

    while (cursor->NextKeyValue(keyBuf, valueBuf) == ErrorCode::OK) {
        size_t newKeyLen = 0;
        char *newKey = RewriteKeyPrefix(keyBuf.data(), keyBuf.size(), newRelfilenode, &newKeyLen);
        if (newKey == NULL) {
            continue;
        }
        ErrorCode ec = mainKV->TxnPut(mainCf, writeTxnInfo, newKey, newKeyLen,
                                      valueBuf.data(), valueBuf.size(), false);
        pfree(newKey);
        if (ec != ErrorCode::OK) {
            return ec;
        }
        (*migratedCount)++;
    }
    return ErrorCode::OK;
}

static bool BeginRestoreMigrationTxn(KVStore *mainKV, KVDBInfo *mainDbInfo, rocksdb::Transaction *&writeTxn,
                              KVDBTxnInfo &writeTxnInfo, CommitSeqNo &commitCsn)
{
    writeTxn = mainKV->BeginTransaction(mainDbInfo->dbID);
    if (writeTxn == nullptr) {
        return false;
    }
    writeTxn->SetName(std::to_string(GetTopTransactionId()));
    Snapshot currentSnapshot = GetTransactionSnapshot();
    commitCsn = currentSnapshot->snapshotcsn;
    writeTxn->SetCsnForValidation(commitCsn);

    writeTxnInfo.dbTxn = writeTxn;
    writeTxnInfo.dbID = mainDbInfo->dbID;
    writeTxnInfo.bucketID = mainDbInfo->bucketID;
    writeTxnInfo.dbTxnReadOnly = false;
    return true;
}

static uint64 FinalizeRestoreMigrationTxn(rocksdb::Transaction *writeTxn, CursorImpl *cursor,
                                    CommitSeqNo commitCsn, KVDBInfo *mainDbInfo, uint64_t migratedCount)
{
    rocksdb::Status prepareStatus = writeTxn->Prepare();
    if (!prepareStatus.ok()) {
        delete cursor;
        delete writeTxn;
        ereport("GS_190205254", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("KV migration prepare failed: %s, bucket=%d, migrated=%lu",
                   prepareStatus.ToString().c_str(), mainDbInfo->bucketID, migratedCount)));
    }

    rocksdb::Status commitStatus = writeTxn->CommitWithCsn(commitCsn);
    if (!commitStatus.ok()) {
        ereport("GS_190205253", WARNING, (errmodule(MOD_KV_STORE),
            errmsg("KV migration commit failed: %s, bucket=%d, migrated=%lu",
                   commitStatus.ToString().c_str(), mainDbInfo->bucketID, migratedCount)));
    }
    delete writeTxn;
    delete cursor;

    return migratedCount;
}

/*
 * Migrate KV entries from restore DB to main DB for a single DB instance.
 * Opens a prefix cursor on restore DB, iterates and writes to main DB with rewritten keys.
 */
static uint64 MigrateOneDBKV(KVStore *restoreKV, KVStore *mainKV,
                             KVDBInfo *restoreDbInfo, KVDBInfo *mainDbInfo,
                             const char *prefixKey, size_t prefixKeyLen,
                             uint32 newRelfilenode, uint32 kvType, Snapshot snapshot)
{
    /* CF handles are indexed by KVType enum value */
    int kvTypeIdx = static_cast<int>(kvType);
    if (kvTypeIdx >= (int)restoreDbInfo->cfHandles.size() ||
        kvTypeIdx >= (int)mainDbInfo->cfHandles.size()) {
        return 0;
    }
    rocksdb::ColumnFamilyHandle *restoreCf = restoreDbInfo->cfHandles[kvTypeIdx];
    rocksdb::ColumnFamilyHandle *mainCf = mainDbInfo->cfHandles[kvTypeIdx];
    if (restoreCf == nullptr || mainCf == nullptr) {
        return 0;
    }

    /* Open prefix cursor on secondary (restore) KVStore */
    vector_mc<rocksdb::ColumnFamilyHandle *> restoreCfList;
    restoreCfList.push_back(restoreCf);
    vector_mc<KVDBInfo *> restoreDbInfoList;
    restoreDbInfoList.push_back(restoreDbInfo);
    CursorImpl *cursor = restoreKV->OpenCursor4Secondary(restoreCfList, restoreDbInfoList,
        prefixKey, prefixKeyLen, nullptr, 0, CursorDirection::FORWARD, snapshot);
    if (cursor == nullptr) {
        return 0;
    }

    /* Begin write transaction on the main KVStore */
    rocksdb::Transaction *writeTxn = nullptr;
    KVDBTxnInfo writeTxnInfo;
    CommitSeqNo commitCsn = 0;
    if (!BeginRestoreMigrationTxn(mainKV, mainDbInfo, writeTxn, writeTxnInfo, commitCsn)) {
        delete cursor;
        return 0;
    }

    uint64_t migratedCount = 0;
    ErrorCode ec = MigrateKVEntries(mainKV, mainCf, &writeTxnInfo, cursor, newRelfilenode, &migratedCount);

    if (ec != ErrorCode::OK) {
        delete cursor;
        delete writeTxn;
        ereport("GS_190205252", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("TxnPut failed during KV migration, ec=%d, migrated=%lu before failure", ec, migratedCount)));
    }

    return FinalizeRestoreMigrationTxn(writeTxn, cursor, commitCsn, mainDbInfo, migratedCount);
}

/* Restore one relation into an already-open target DB without a secondary DB. */
static rocksdb::Status MigrateTableSstPackage(KVStore *mainKV, KVDBInfo *mainDbInfo,
    const std::string &packageDir, uint32 backupRel, uint32 newRel,
    uint32 kvType, uint64 backupCsn, uint64 *migratedCount)
{
    if (mainDbInfo == nullptr || mainDbInfo->db == nullptr) {
        return rocksdb::Status::InvalidArgument("target KVDB is unavailable");
    }
    auto *txnDb = dynamic_cast<rocksdb::TransactionDB *>(mainDbInfo->db);
    if (txnDb == nullptr) {
        return rocksdb::Status::InvalidArgument("target KVDB is not a transaction DB");
    }
    rocksdb::GaussdbBackupColumnFamilies cfs{
        mainKV->GetCFHandle<KVType::KV_CUDESC>(mainDbInfo->dbID),
        mainKV->GetCFHandle<KVType::KV_DELTA>(mainDbInfo->dbID)};
    rocksdb::GaussdbBackupColumnFamily cfKind =
        kvType == static_cast<uint32>(KVType::KV_CUDESC)
            ? rocksdb::GaussdbBackupColumnFamily::kCUDesc
            : rocksdb::GaussdbBackupColumnFamily::kDelta;
    rocksdb::ColumnFamilyHandle *targetCf =
        cfKind == rocksdb::GaussdbBackupColumnFamily::kCUDesc ? cfs.cudesc : cfs.delta;
    if (targetCf == nullptr) {
        return rocksdb::Status::InvalidArgument("target CF is unavailable");
    }
    std::unique_ptr<rocksdb::Transaction> txn(mainKV->BeginTransaction(mainDbInfo->dbID));
    if (!txn) return rocksdb::Status::IOError("cannot start target KV transaction");
    rocksdb::Status s = txn->SetName(std::to_string(GetTopTransactionId()));
    Snapshot currentSnapshot = GetTransactionSnapshot();
    CommitSeqNo commitCsn = currentSnapshot->snapshotcsn;
    if (s.ok()) s = txn->SetCsnForValidation(commitCsn);
    if (!s.ok()) return s;
    KVDBTxnInfo txnInfo{};
    txnInfo.dbTxn = txn.get();
    txnInfo.dbID = mainDbInfo->dbID;
    txnInfo.bucketID = mainDbInfo->bucketID;
    txnInfo.dbTxnReadOnly = false;
    rocksdb::GaussdbBackupRelation relation{cfKind, MyDatabaseId, backupRel, backupCsn};
    rocksdb::TableRestoreResult result;
    s = rocksdb::TableBackupEngine::RestoreColumnFamilyBackup(
        txnDb, cfs, packageDir, relation,
        [&](rocksdb::GaussdbBackupColumnFamily, const rocksdb::Slice &key,
            const rocksdb::Slice &value) -> rocksdb::Status {
            size_t rewrittenLen = 0;
            char *rewritten = RewriteKeyPrefix(key.data(), key.size(), newRel, &rewrittenLen);
            if (rewritten == nullptr) return rocksdb::Status::Corruption("invalid source relation key");
            volatile ErrorCode ec = ErrorCode::OK;
            char *volatile pgError = nullptr;
            MemoryContext oldContext = CurrentMemoryContext;
            PG_TRY();
            {
                ec = mainKV->TxnPut(targetCf, &txnInfo, rewritten, rewrittenLen,
                                    value.data(), value.size(), false);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(oldContext);
                ErrorData *data = CopyErrorData();
                FlushErrorState();
                pgError = pstrdup(data != nullptr && data->message != nullptr
                                      ? data->message : "KVStore::TxnPut failed");
                if (data != nullptr) FreeErrorData(data);
            }
            PG_END_TRY();
            pfree(rewritten);
            if (pgError != nullptr) {
                std::string error(pgError);
                pfree(pgError);
                return rocksdb::Status::IOError(error);
            }
            return ec == ErrorCode::OK
                ? rocksdb::Status::OK()
                : rocksdb::Status::IOError("KVStore::TxnPut failed: " +
                                            std::to_string(static_cast<int>(ec)));
        }, &result, rocksdb::Env::Default());
    if (s.ok()) s = txn->Prepare();
    if (s.ok()) s = txn->CommitWithCsn(commitCsn);
    if (!s.ok()) {
        txn->Rollback().PermitUncheckedError();
        return s;
    }
    *migratedCount = result.entry_count;
    return rocksdb::Status::OK();
}

Datum pg_restore_kv_from_backup(PG_FUNCTION_ARGS)
{
    if (!g_enableLSMEngine || !IS_PGXC_DATANODE) {
        PG_RETURN_BOOL(false);
    }

    uint64 vgroupId = PG_GETARG_UINT64(0);
    uint32 backupRelfilenode = PG_GETARG_UINT32(1);
    uint32 newRelfilenode = PG_GETARG_UINT32(2);
    uint64 csn = PG_GETARG_UINT64(3);
    uint32 kvType = PG_GETARG_UINT32(4);

    KVStoreManager *kvStoreMgr = KVStoreManager::GetInstance();
    Oid tblSpcOid = GetKvstoreTablespaceOid();

    KVStore *mainKV = kvStoreMgr->GetKVStore(vgroupId, tblSpcOid);
    if (mainKV == nullptr) {
        ereport("GS_190205249", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("main KVStore not available: main=%p", mainKV)));
        PG_RETURN_BOOL(false);
    }
    if ((kvType != static_cast<uint32>(KVType::KV_CUDESC) &&
         kvType != static_cast<uint32>(KVType::KV_DELTA)) ||
        backupRelfilenode == 0 || newRelfilenode == 0 || csn == 0) {
        ereport("GS_190205298", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("invalid table SST restore parameters")));
    }
    DNKVStoreBucketInfo bucketInfo;
    errno_t rc = memset_s(&bucketInfo, sizeof(bucketInfo), 0, sizeof(bucketInfo));
    securec_check(rc, "\0", "\0");
    bool found = false;
    LWLockAcquire(KVSTORE_BUCKET_INFO_LOCK, LW_SHARED);
    int groupCount = GET_KVSTORE_DN_BUCKET_NUM();
    for (int i = 0; i < groupCount; ++i) {
        if (g_kvstore_dn_bucket_info[i].vgroup_cf_start == vgroupId) {
            bucketInfo = g_kvstore_dn_bucket_info[i];
            found = true;
            break;
        }
    }
    LWLockRelease(KVSTORE_BUCKET_INFO_LOCK);
    if (!found) {
        ereport("GS_190205301", ERROR, (errmodule(MOD_KV_STORE),
            errmsg("vgroup %lu has no local bucket information", vgroupId)));
    }
    char *restoreRoot = GetCvwRestoreKvPath();
    for (uint32_t i = 0; i < bucketInfo.node_bucket_count; i++) {
        int bucketId = bucketInfo.node_bucket_map[i];
        vector_mc<KVDBInfo *> mainDbInfos;
        mainKV->GetDBInfos(bucketId, mainDbInfos);
        if (mainDbInfos.empty()) {
            pfree(restoreRoot);
            ereport("GS_190205299", ERROR, (errmodule(MOD_KV_STORE),
                errmsg("target KVDB not found for bucket %d", bucketId)));
        }
        for (KVDBInfo *mainDbInfo : mainDbInfos) {
            if (mainDbInfo == nullptr) {
                pfree(restoreRoot);
                ereport("GS_190205302", ERROR, (errmodule(MOD_KV_STORE),
                    errmsg("null target KVDB for bucket %d", bucketId)));
            }
            uint64 migratedCount = 0;
            char *error = nullptr;
            {
                std::string packageDir = std::string(restoreRoot) + "/" +
                    std::to_string(mainDbInfo->dbID) + "/table_sst";
                rocksdb::Status status = MigrateTableSstPackage(mainKV, mainDbInfo,
                    packageDir, backupRelfilenode, newRelfilenode, kvType, csn, &migratedCount);
                if (!status.ok()) error = pstrdup(status.ToString().c_str());
            }
            if (error != nullptr) {
                pfree(restoreRoot);
                ereport("GS_190205300", ERROR, (errmodule(MOD_KV_STORE),
                    errmsg("table SST restore failed for bucket %d: %s", bucketId, error)));
            }
            ereport("GS_190205250", LOG, (errmodule(MOD_KV_STORE),
                errmsg("migrated %lu KV entries: bucket=%d, kvType=%u, backupRel=%u, newRel=%u",
                       migratedCount, bucketId, kvType, backupRelfilenode, newRelfilenode)));
        }
    }

    pfree(restoreRoot);

    PG_RETURN_BOOL(true);
}
/*
 * Recursively walk rtable, get (relOid, parentOid) lists from RTEs
 * marked with isFlushShareRead.
 */
static void GetCVWShareReadOids(List *rtable, PlannedStmt *planstmt,
                                           List **relOids, List **parentOids,
                                           Oid *sourceGroupOid)
{
    check_stack_depth();
    ListCell *cell;
    foreach(cell, rtable) {
        RangeTblEntry *rte = (RangeTblEntry *)lfirst(cell);
        if (rte->rtekind == RTE_RELATION && rte->v3_cross_vw && rte->isFlushShareRead) {
            if (!OidIsValid(*sourceGroupOid)) {
                *sourceGroupOid = rte->sourceGroup;
            }
            Assert(*sourceGroupOid  == rte->sourceGroup);
            Relation rel = relation_open(rte->relid, AccessShareLock);
            if (RelationIsPartitioned(rel)) {
                List *partitionList = relationGetPartitionList(rel, NoLock);
                if (partitionList != NIL) {
                    bool *partFilter = BuildPlanPartitionFilter(rel, planstmt, partitionList);
                    int partSeq = 0;
                    ListCell *partCell;
                    foreach(partCell, partitionList) {
                        Partition part = (Partition)lfirst(partCell);
                        if (partFilter == NULL || partFilter[partSeq]) {
                            *relOids = lappend_oid(*relOids, part->pd_id);
                            *parentOids = lappend_oid(*parentOids, rte->relid);
                        }
                        partSeq++;
                    }
                    if (partFilter != NULL) {
                        pfree_ext(partFilter);
                    }
                    releasePartitionList(rel, &partitionList, NoLock);
                }
            } else {
                *relOids = lappend_oid(*relOids, rte->relid);
                *parentOids = lappend_oid(*parentOids, InvalidOid);
            }
            relation_close(rel, AccessShareLock);
        } else if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL) {
            GetCVWShareReadOids(rte->subquery->rtable, planstmt,
                                          relOids, parentOids, sourceGroupOid);
        }
    }
}

/*
 * Convert a List of Oid to a space-separated string.
 */
static char *BuildSpaceSeparatedOidString(List *oidList)
{
    StringInfoData buf;
    initStringInfo(&buf);
    bool first = true;
    ListCell *cell;
    foreach(cell, oidList) {
        Oid oid = lfirst_oid(cell);
        if (!first) {
            appendStringInfoChar(&buf, ' ');
        }
        appendStringInfo(&buf, "%u", oid);
        first = false;
    }
    return buf.data;
}

/*
 * DoCatchupForTargetVW: perform catchup on target VW after flush
 * On failure, resets flushCSN on source VW DNs and rethrows error.
 */
static void DoCatchupForTargetVW(const char *sourceName)
{
    MemoryContext oldcontext = CurrentMemoryContext;
    Oid myGroup = PgxcGetComputeGroupOrUserGroup();
    if (!OidIsValid(myGroup)) {
        return;
    }

    char *targetName = get_pgxc_groupname(myGroup);
    if (targetName == NULL) {
        ereport("GS_190205121", ERROR, (errmodule(MOD_KV_STORE), errmsg("PGXC Group not found by group oid %u", myGroup)));
    }

    NameData srcNameData;
    NameData tgtNameData;
    namestrcpy(&srcNameData, sourceName);
    namestrcpy(&tgtNameData, targetName);

    PG_TRY();
    {
        DirectFunctionCall2(pgxc_cvw_readvw_aysnc, NameGetDatum(&srcNameData), NameGetDatum(&tgtNameData));
    }
    PG_CATCH();
    {
        /* Catchup failed - reset flushCSN on source VW DNs */
        DirectFunctionCall1(pgxc_reset_flush_csn, CStringGetDatum(sourceName));
        
        /* Reset succeeded, throw error with original message */
        ereport("GS_190205256", ERROR,
            (errmodule(MOD_KV_STORE),
             errmsg("cvw catchup failed (flushCSN has been reset on source VW %s): %s", sourceName, GetExceptionMsg())));
    }
    PG_END_TRY();

    MemoryContextSwitchTo(oldcontext);
    pfree_ext(targetName);
}

/*
 * before execute CVW share read plan, we need check and do flush on sourceVW if need 
 * and then do catchup on computeVW if sourceVW did flush.
 */
void CheckAndFlushForLSMShareRead(PlannedStmt *plannedstmt, uint32 eflags)
{
    if (!g_enableLsmCvwFlushRead) {
        return;
    }

    /* EXPLAIN only does not need to flush */
    if (eflags & EXEC_FLAG_EXPLAIN_ONLY) {
        return;
    }

    /* DDL or vacuum do not support cvw share data. */
    if (plannedstmt == NULL || !IS_DML_CMD(plannedstmt->commandType)) {
        return;
    }

    List *relOids = NIL;
    List *parentOids = NIL;
    Oid sourceGroupOid = InvalidOid;
    /* traverse rangeTableEntrys and get oids of all table need CVW share read */
    GetCVWShareReadOids(plannedstmt->rtable, plannedstmt, &relOids, &parentOids, &sourceGroupOid);
    if (relOids == NIL) {
        return;
    }
    Assert(OidIsValid(sourceGroupOid));
    /* build oid strings and call  pgxc_check_and_flush_lsm*/
    char *relOidStr = BuildSpaceSeparatedOidString(relOids);
    char *parentOidStr = BuildSpaceSeparatedOidString(parentOids);
    char *sourceName = get_pgxc_groupname(sourceGroupOid);
    if (sourceName == NULL) {
        pfree_ext(relOidStr);
        pfree_ext(parentOidStr);
        ereport("GS_190205121", ERROR, (errmodule(MOD_KV_STORE), errmsg("PGXC Group not found by group oid %u", sourceGroupOid)));
    }
    
    Datum flushResult = DirectFunctionCall3(pgxc_check_and_flush_lsm, CStringGetDatum(sourceName), CStringGetTextDatum(relOidStr), CStringGetTextDatum(parentOidStr));
    int64 flushedCount = DatumGetInt64(flushResult);

    /* if any DN flushed, do catchup on targetVW */
    if (flushedCount) {
        DoCatchupForTargetVW(sourceName);
    }
    pfree_ext(sourceName);
    pfree_ext(relOidStr);
    pfree_ext(parentOidStr);
}
