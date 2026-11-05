/*-------------------------------------------------------------------------
 *
 * kv_cvw_utils.h
 *    Definition of Cross-vw Scenario Functions in LSM Storage
 *
 * IDENTIFICATION
 *    Code/src/include/access/rocksdb/kvstore/kv_cvw_utils.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef KV_CVW_UTILS_H
#define KV_CVW_UTILS_H

struct PlannedStmt;
#include "utils/relcache.h"
#include "pgxc/locator.h"

extern THR_LOCAL bool g_enableLsmCvwDelayedRead;
extern THR_LOCAL bool g_enableLsmCvwFlushRead;

#define ENABLE_LSM_CVW_SHARE_READ (g_enableLSMEngine && (g_enableLsmCvwDelayedRead || g_enableLsmCvwFlushRead))

extern pg_atomic_uint64 g_lastFlushCSN;

typedef struct cvw_kvstore_entry {
    uint64 vgroup_cf_start;
    uint32 vgroup_cf_count;
    CommitSeqNo csn;
} cvw_kvstore_entry;

extern void SetCvwKVStoreNodeBucketInfo(DNKVStoreBucketInfo& info);
extern void CvwKVStoreUpsertVgroup(uint64 vgroup_cf_start, uint32 vgroup_cf_count, CommitSeqNo csn);

// cvw kvstore build and destory
extern Datum pg_cvw_kvstore_add_vgroup(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_add_vgroup(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_remove_vgroup(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_remove_vgroup(PG_FUNCTION_ARGS);

// cvw rocksdb meta share
extern Datum pg_cvw_writevw_async(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_writevw_aysnc(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_readvw_aysnc(PG_FUNCTION_ARGS);
extern Datum pgxc_check_and_flush_lsm(PG_FUNCTION_ARGS);
extern Datum pg_check_and_flush_lsm(PG_FUNCTION_ARGS);
extern Datum pg_reset_flush_csn(PG_FUNCTION_ARGS);
extern Datum pgxc_reset_flush_csn(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_write_meta_to_obs(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_write_meta_to_obs(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_get_meta_from_obs(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_get_meta_from_obs(PG_FUNCTION_ARGS);

// cvw cudesc/delta/index share
extern Datum pgxc_cvw_kvstore_do_checkpoint(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_set_csn(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_set_duration(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_set_upto_csn(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_set_query_csn(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_wait_prepared_by_csn(PG_FUNCTION_ARGS);

// cvw kvstore startup/shutdown to reload rocksdb manifest
extern Datum pg_cvw_kvstore_startup(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_startup(PG_FUNCTION_ARGS);
extern Datum pg_cvw_kvstore_shutdown(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_shutdown(PG_FUNCTION_ARGS);

// cvw kvstore rocksdb secondary instance do manifest catchup
extern Datum pg_cvw_kvstore_do_catchup(PG_FUNCTION_ARGS);
extern Datum pgxc_cvw_kvstore_do_catchup(PG_FUNCTION_ARGS);
extern void CheckAndFlushForLSMShareRead(PlannedStmt *plannedstmt, uint32 eflags);

/* timeout (ms) for waiting prepared transactions to finish during cvw checkpoint */
#define KVSTORE_CKPT_WAIT_TIMEOUT 60000
/* poll interval (ms) for checking prepared transaction count */
#define KVSTORE_CKPT_WAIT_POLL_INTERVAL 100

// restore kvstore (zero-copy backup restore)
extern Datum pg_restore_kvstore_start_up(PG_FUNCTION_ARGS);
extern Datum pgxc_restore_kvstore_start_up(PG_FUNCTION_ARGS);
extern Datum pg_shutdown_restore_kvstore(PG_FUNCTION_ARGS);
extern Datum pgxc_shutdown_restore_kvstore(PG_FUNCTION_ARGS);
extern Datum pg_restore_kv_from_backup(PG_FUNCTION_ARGS);
extern Datum pgxc_restore_kv_from_backup(PG_FUNCTION_ARGS);
extern Datum pg_backup_table_ssts(PG_FUNCTION_ARGS);

#endif
