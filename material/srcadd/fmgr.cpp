/* -------------------------------------------------------------------------
 *
 * fmgr.c
 * The Postgres function manager.
 *
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 * src/backend/utils/fmgr/fmgr.c
 *
 * -------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/tuptoaster.h"
#include "bulkload/dist_fdw.h"
#include "catalog/pg_language.h"
#include "catalog/pg_proc.h"
#include "commands/proclang.h"
#include "commands/user.h"
#include <dlfcn.h>
#include "executor/cte/executor.h"
#include "executor/functions.h"
#include "executor/spi/spi.h"
#include "gc_fdw.h"
#include "io/resource_manager.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "postmaster/fencedudf.h"
#include "pgstat_report.h"
#include "storage/dfs/iceberg_metadata_table.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/behavior_compat_options.h"
#include "utils/builtins.h"
#include "utils/fmgrtab.h"
#include "utils/guc.h"
#include "utils/hive_compat_options.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/pgstatfuncs.h"
#include "utils/plpgsql.h"
#include "access/cstore/cstore_cudesc_kv_utils.h"
#include "access/rocksdb/clsmelastic.h"
#include "access/rocksdb/clsm.h"
#include "access/rocksdb/clsmstats.h"
#include "access/rocksdb/kvstore/kv_cvw_utils.h"
#include "log_fdw.h"
#include <unordered_map>
#include "utils/cache/knl_localsysdbcache.h"
#include "pgxc/barrier.h"

/*
 * Hooks for function calls
 */
THR_LOCAL PGDLLIMPORT needs_fmgr_hook_type needs_fmgr_hook = NULL;
THR_LOCAL PGDLLIMPORT fmgr_hook_type fmgr_hook = NULL;

/*
 * Declaration for old-style function pointer type.  This is now used only
 * in fmgr_oldstyle() and is no longer exported.
 *
 * The m68k SVR4 ABI defines that pointers are returned in %a0 instead of
 * %d0. So if a function pointer is declared to return a pointer, the
 * compiler may look only into %a0, but if the called function was declared
 * to return an integer type, it puts its value only into %d0. So the
 * caller doesn't pick up the correct return value. The solution is to
 * declare the function pointer to return int, so the compiler picks up the
 * return value from %d0. (Functions returning pointers put their value
 * *additionally* into %d0 for compatibility.) The price is that there are
 * some warnings about int->pointer conversions ... which we can suppress
 * with suitably ugly casts in fmgr_oldstyle().
 */
#if (defined(__mc68000__) || (defined(__m68k__))) && defined(__ELF__)
typedef int32 (*func_ptr)();
typedef int32 (*func_ptr_p1)(void *);
typedef int32 (*func_ptr_pp)(Datum, void *);
typedef int32 (*func_ptr_p2)(Datum, void *);
typedef int32 (*func_ptr_p3)(Datum, Datum, Datum);
typedef int32 (*func_ptr_p4)(Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p5)(Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p6)(Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p7)(Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p8)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p9)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p10)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p11)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p12)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef int32 (*func_ptr_p13)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum);
typedef int32 (*func_ptr_p14)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum);
typedef int32 (*func_ptr_p15)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum, Datum);
typedef int32 (*func_ptr_p16)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum, Datum, Datum);
#else
typedef char *(*func_ptr)();
typedef char *(*func_ptr_p1)(void *);
typedef char *(*func_ptr_pp)(Datum, void *);
typedef char *(*func_ptr_p2)(Datum, Datum);
typedef char *(*func_ptr_p3)(Datum, Datum, Datum);
typedef char *(*func_ptr_p4)(Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p5)(Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p6)(Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p7)(Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p8)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p9)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p10)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p11)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p12)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum);
typedef char *(*func_ptr_p13)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum);
typedef char *(*func_ptr_p14)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum);
typedef char *(*func_ptr_p15)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum, Datum);
typedef char *(*func_ptr_p16)(Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum, Datum,
    Datum, Datum, Datum);
#endif

/*
 * For an oldstyle function, fn_extra points to a record like this:
 */
typedef struct {
    func_ptr func;                     /* Address of the oldstyle function */
    bool arg_toastable[FUNC_MAX_ARGS]; /* is n'th arg of a toastable
                                                 * datatype? */
} Oldstyle_fnextra;

/*
 * Hashtable for fast lookup of external C functions
 */
typedef struct {
    /* fn_oid is the hash key and so must be first! */
    Oid fn_oid;            /* OID of an external C function */
    TransactionId fn_xmin; /* for checking up-to-dateness */
    ItemPointerData fn_tid;
    PGFunction user_fn;             /* the function's address */
    const Pg_finfo_record *inforec; /* address of its info record */
} CFuncHashTabEntry;

void *g_plpythonHandler = NULL;
PLPythonFunction g_plpythonValidator = NULL;
PLPythonFunction g_plpythonCallHandler = NULL;
PLPythonFunction g_plpythonInlineHandler = NULL;

#define PYTHON_NAME "python3"
#define PYTHON_VERSION "3.12"

void LoadPlPythonModule()
{
    Assert(g_plpythonHandler == NULL);

    char pythonHome[MAXPGPATH] = {0};
    char pythonPath[MAXPGPATH] = {0};
    char pythonLib[MAXPGPATH] = {0};
    char plpythonLib[MAXPGPATH] = {0};

    const char *basepath = gs_getenv_r("GAUSSHOME");
    if (basepath == NULL) {
        ereport("GS_208140058", ERROR,
            (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("Environment variable $GAUSSHOME have not been set!")));
    }

    int rc = sprintf_s(pythonHome, MAXPGPATH, "%s/lib/%s", basepath, PYTHON_NAME);
    securec_check_ss(rc, "\0", "\0");
    rc = sprintf_s(pythonPath, MAXPGPATH, "%s/lib/%s/lib/python%s", basepath, PYTHON_NAME, PYTHON_VERSION);
    securec_check_ss(rc, "\0", "\0");
    rc = sprintf_s(pythonLib, MAXPGPATH, "%s/lib/%s/lib/libpython%s.so", basepath, PYTHON_NAME, PYTHON_VERSION);
    securec_check_ss(rc, "\0", "\0");
    rc = sprintf_s(plpythonLib, MAXPGPATH, "%s/lib/libplpython.so", basepath);
    securec_check_ss(rc, "\0", "\0");

    setenv("PYTHONHOME", pythonHome, 1);
    setenv("PYTHONPATH", pythonPath, 1);

    void *python3Handler = dlopen(pythonLib, RTLD_NOW | RTLD_GLOBAL);
    if (python3Handler == NULL) {
        ereport("GS_208140157", ERROR, (errmodule(MOD_UDF), errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            errmsg("internal_load_library %s failed: %m", pythonLib)));
    }

    g_plpythonHandler = dlopen(plpythonLib, RTLD_NOW | RTLD_GLOBAL);
    if (g_plpythonHandler == NULL) {
        ereport("GS_208140157", ERROR, (errmodule(MOD_UDF), errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            errmsg("internal_load_library %s failed: %m", plpythonLib)));
    }

    g_plpythonValidator = (PLPythonFunction)dlsym(g_plpythonHandler, "PlpythonValidator");
    g_plpythonCallHandler = (PLPythonFunction)dlsym(g_plpythonHandler, "PlpythonCallHandler");
    g_plpythonInlineHandler = (PLPythonFunction)dlsym(g_plpythonHandler, "PlpythonInlineHandler");

    if (g_plpythonValidator == NULL || g_plpythonCallHandler == NULL || g_plpythonInlineHandler == NULL) {
        ereport("GS_208140170", ERROR, (errmodule(MOD_UDF), errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            errmsg("Python UDF load plpython module failed.")));
    }
}

Datum fake_plpython_validator(PG_FUNCTION_ARGS)
{
    if (g_plpythonHandler == NULL) {
        LoadPlPythonModule();
    }
    return g_plpythonValidator(fcinfo);
}

Datum fake_plpython_call_handler(PG_FUNCTION_ARGS)
{
    if (g_plpythonHandler == NULL) {
        LoadPlPythonModule();
    }
    return g_plpythonCallHandler(fcinfo);
}

Datum fake_plpython_inline_handler(PG_FUNCTION_ARGS)
{
    if (g_plpythonHandler == NULL) {
        LoadPlPythonModule();
    }
    return g_plpythonInlineHandler(fcinfo);
}

static const std::unordered_map<std::string, PGFunction> PLPGSQL_FUNCTION_MAP = {
    /* operational_backup */
    {"backup_cbm_force_track", pg_cbm_force_track},
    {"backup_cbm_get_changed_block", pg_cbm_get_changed_block},
    {"backup_cbm_get_merged_file", pg_cbm_get_merged_file},
    {"backup_cbm_recycle_file", pg_cbm_recycle_file},
    {"backup_cbm_tracked_location", pg_cbm_tracked_location},
    {"backup_create_restore_point", pg_create_restore_point},
    {"backup_disable_delay_ddl_recycle", pg_disable_delay_ddl_recycle},
    {"backup_disable_delay_xlog_recycle", pg_disable_delay_xlog_recycle},
    {"backup_enable_delay_ddl_recycle", pg_enable_delay_ddl_recycle},
    {"backup_enable_delay_xlog_recycle", pg_enable_delay_xlog_recycle},
    {"backup_start", pg_start_backup},
    {"backup_stop", pg_stop_backup},
    {"backup_switch_xlog", pg_switch_xlog},
    {"backup_xlog_insert_location", pg_current_xlog_insert_location},
    {"backup_xlog_location", pg_current_xlog_location},
    {"backup_xlog_location_diff", pg_xlog_location_diff},
    {"backup_xlogfile", pg_xlogfile_name},
    {"backup_xlogfile_offset", pg_xlogfile_name_offset},
    {"backup_invalidate_restore_clog", pg_invalidate_restore_clog},

    /* operational_cgroup */
    {"cgroup_all_info", gs_all_control_group_info},
    {"cgroup_all_nodegroup_info", gs_all_nodegroup_control_group_info},
    {"cgroup_config", pg_control_group_config},
    {"cgroup_get_info", pg_stat_get_cgroup_info},
    {"cgroup_info", gs_control_group_info},
    {"cgroup_map_ng_conf", gs_cgroup_map_ng_conf},
    {"cgroup_map_reload_conf", gs_cgroup_map_reload_conf},
    {"cgroup_wlm_switch_cgroup", gs_wlm_switch_cgroup},
    /* functional_clog */
    {"clog_fault_inject", gs_fault_inject},
    {"clog_parse", pg_parse_clog},
    /* operational_cudesc */
    {"cudesc_apply_changes", pg_apply_cudesc_changes},
    {"cudesc_apply_changes_all", pgxc_apply_cudesc_changes},
    {"cudesc_apply_changes_left_snap", pg_apply_cudesc_changes_left_snap},
    {"cudesc_apply_changes_left_snap_all", pgxc_apply_cudesc_changes_left_snap},
    {"cudesc_apply_changes_restart", pg_apply_cudesc_changes_restart},
    {"cudesc_apply_changes_restart_all", pgxc_apply_cudesc_changes_restart},
    {"cudesc_clean_cudesc_srcinfo", gs_clean_cudesc_srcinfo},
    {"cudesc_delete_fine_dr_info", pgxc_delete_fine_dr_info},
    {"cudesc_do_clean_restore", gs_do_clean_restore},
    {"cudesc_do_commit_restore", gs_do_commit_restore},
    {"cudesc_export_changes", pg_export_cudesc_changes},
    {"cudesc_export_changes_all", pgxc_export_cudesc_changes},
    {"cudesc_export_changes_left_snap", pg_export_cudesc_changes_left_snap},
    {"cudesc_export_changes_left_snap_all", pgxc_export_cudesc_changes_left_snap},
    {"cudesc_export_changes_restart", pg_export_cudesc_changes_restart},
    {"cudesc_export_changes_restart_all", pgxc_export_cudesc_changes_restart},
    {"cudesc_export_diff_cudesc", pg_export_diff_cudesc},
    {"cudesc_export_diff_cudesc_all", pgxc_export_diff_cudesc},
    {"cudesc_export_operation_changes", pgxc_export_operation_changes},
    {"cudesc_get_changes", pg_get_cudesc_changes},
    {"cudesc_get_changes_left_snap", pg_get_cudesc_changes_left_snap},
    {"cudesc_get_changes_restart", pg_get_cudesc_changes_restart},
    {"cudesc_get_name", pg_get_cudesc_name},
    {"cudesc_get_raw_csn", pgxc_get_raw_csn},
    {"cudesc_is_committed_restore", gs_is_committed_restore},
    {"cudesc_parallel_execute", pgxc_cudesc_parallel_execute},
    {"cudesc_peek_changes", pg_peek_cudesc_changes},
    {"cudesc_peek_changes_left_snap", pg_peek_cudesc_changes_left_snap},
    {"cudesc_peek_changes_restart", pg_peek_cudesc_changes_restart},
    {"cudesc_prepared_xact_restore", gs_prepared_xact_restore},
    {"cudesc_replay_changes", pg_replay_cudesc_changes},
    {"cudesc_replay_changes_all", pgxc_replay_cudesc_changes},
    {"cudesc_restart_snap", pg_advance_cudesc_restart_snap},
    {"cudesc_restart_snap_all", pgxc_advance_cudesc_restart_snap},
    {"cudesc_restart_snap_assigned", pg_advance_cudesc_restart_snap_assigned},
    {"cudesc_restart_snap_assigned_all", pgxc_advance_cudesc_restart_snap_assigned},
    {"cudesc_set_insync", pg_set_cudesc_insync},
    {"cudesc_start_redo_restore", gs_start_redo_restore},
    {"cudesc_test_pop_active_snapshot", pg_cudesc_test_pop_active_snapshot},
    {"cudesc_test_push_active_snapshot", pg_cudesc_test_push_active_snapshot},
    {"cudesc_test_set_sync_point", pg_cudesc_test_set_sync_point},
    {"cudesc_test_start_peek", pg_cudesc_test_start_peek},
    {"cudesc_test_wait_sync_point", pg_cudesc_test_wait_sync_point},
    {"cudesc_transaction_enable_interruptible", pg_transaction_enable_interruptible},
    {"cudesc_update_fine_dr_info", pgxc_update_fine_dr_info},

    /* kvstore */
    {"gs_kvstore_checkpoint", gs_kvstore_checkpoint},
    {"kvstore_checkpoint", kvstore_checkpoint},
    {"gs_shutdown_kvstore", gs_shutdown_kvstore},
    {"shutdown_kvstore", shutdown_kvstore},
    {"gs_startup_kvstore", gs_startup_kvstore},
    {"startup_kvstore", startup_kvstore},
    {"gs_write_kvstore_meta_to_obs", gs_write_kvstore_meta_to_obs},
    {"write_kvstore_meta_to_obs", write_kvstore_meta_to_obs},
    {"gs_destroy_kvstore", gs_destroy_kvstore},
    {"destroy_kvstore", destroy_kvstore},
    {"gs_lsm_compact_db", gs_lsm_compact_db},
    {"lsm_compact_db", lsm_compact_db},
    {"gs_lsm_compact_relation", gs_lsm_compact_relation},
    {"lsm_compact_relation", lsm_compact_relation},
    {"gs_get_kvstore_db_comp_stats", gs_get_kvstore_db_comp_stats},
    {"get_kvstore_db_comp_stats", get_kvstore_db_comp_stats},
    {"gs_get_kvstore_db_stall_detail_stats", gs_get_kvstore_db_stall_detail_stats},
    {"get_kvstore_db_stall_detail_stats", get_kvstore_db_stall_detail_stats},
    {"gs_get_kvstore_stats", gs_get_kvstore_stats},
    {"get_kvstore_stats", get_kvstore_stats},
    {"gs_get_kv_lock_status", gs_get_kv_lock_status},
    {"get_kv_lock_status", get_kv_lock_status},
    {"pg_lsm_elastic_modify_pgxcclass", pg_lsm_elastic_modify_pgxcclass},
    {"pg_lsm_elastic_obtain_nodeids", pg_lsm_elastic_obtain_nodeids},

    /* cvw kvstore */
    {"pgxc_cvw_kvstore_add_vgroup", pgxc_cvw_kvstore_add_vgroup},
    {"pg_cvw_kvstore_add_vgroup", pg_cvw_kvstore_add_vgroup},
    {"pgxc_cvw_kvstore_remove_vgroup", pgxc_cvw_kvstore_remove_vgroup},
    {"pg_cvw_kvstore_remove_vgroup", pg_cvw_kvstore_remove_vgroup},
    {"pg_cvw_kvstore_write_meta_to_obs", pg_cvw_kvstore_write_meta_to_obs},
    {"pgxc_cvw_kvstore_write_meta_to_obs", pgxc_cvw_kvstore_write_meta_to_obs},
    {"pg_cvw_kvstore_get_meta_from_obs", pg_cvw_kvstore_get_meta_from_obs},
    {"pgxc_cvw_kvstore_get_meta_from_obs", pgxc_cvw_kvstore_get_meta_from_obs},
    {"pgxc_cvw_kvstore_do_checkpoint", pgxc_cvw_kvstore_do_checkpoint},
    {"pg_cvw_kvstore_set_csn", pg_cvw_kvstore_set_csn},
    {"pg_cvw_kvstore_set_duration", pg_cvw_kvstore_set_duration},
    {"pg_cvw_kvstore_set_upto_csn", pg_cvw_kvstore_set_upto_csn},
    {"pg_cvw_kvstore_set_query_csn", pg_cvw_kvstore_set_query_csn},
    {"pg_cvw_kvstore_wait_prepared_by_csn", pg_cvw_kvstore_wait_prepared_by_csn},
    {"pg_cvw_kvstore_startup", pg_cvw_kvstore_startup},
    {"pgxc_cvw_kvstore_startup", pgxc_cvw_kvstore_startup},
    {"pg_cvw_kvstore_shutdown", pg_cvw_kvstore_shutdown},
    {"pgxc_cvw_kvstore_shutdown", pgxc_cvw_kvstore_shutdown},
    {"pg_cvw_kvstore_do_catchup", pg_cvw_kvstore_do_catchup},
    {"pgxc_cvw_kvstore_do_catchup", pgxc_cvw_kvstore_do_catchup},
    {"pg_cvw_writevw_async", pg_cvw_writevw_async},
    {"pgxc_cvw_writevw_aysnc", pgxc_cvw_writevw_aysnc},
    {"pgxc_cvw_readvw_aysnc", pgxc_cvw_readvw_aysnc},
    {"pgxc_check_and_flush_lsm", pgxc_check_and_flush_lsm},
    {"pg_check_and_flush_lsm", pg_check_and_flush_lsm},
    {"pg_reset_flush_csn", pg_reset_flush_csn},
    {"pgxc_reset_flush_csn", pgxc_reset_flush_csn},

    /* restore kvstore */
    {"pgxc_restore_kvstore_start_up", pgxc_restore_kvstore_start_up},
    {"pg_restore_kvstore_start_up", pg_restore_kvstore_start_up},
    {"pgxc_shutdown_restore_kvstore", pgxc_shutdown_restore_kvstore},
    {"pg_shutdown_restore_kvstore", pg_shutdown_restore_kvstore},
    {"pgxc_restore_kv_from_backup", pgxc_restore_kv_from_backup},
    {"pg_restore_kv_from_backup", pg_restore_kv_from_backup},
    {"pg_backup_table_ssts", pg_backup_table_ssts},

    /* backup delay */
    {"pgxc_group_add_roach_subscription", pgxc_group_add_roach_subscription},
    {"pg_create_csn_barrier", pg_create_csn_barrier},
    {"gs_reset_roach_information", gs_reset_roach_information},

    /* lsmbackup */
    {"gs_lstore_lsmbackupstate", gs_lstore_lsmbackupstate},
    {"gs_lstore_beginbackup", gs_lstore_beginbackup},
    {"gs_lstore_getlivefiles", gs_lstore_getlivefiles},
    {"gs_lstore_endbackup", gs_lstore_endbackup},
    {"gs_get_kvstore_meta_from_obs", gs_get_kvstore_meta_from_obs},
    {"get_kvstore_meta_from_obs", get_kvstore_meta_from_obs},
    {"gs_clean_kvstore_meta", gs_clean_kvstore_meta},
    {"clean_kvstore_meta", clean_kvstore_meta},
    {"gs_wait_lsm_standby_apply", gs_wait_lsm_standby_apply},
    {"pg_lock_for_lsm_offline_dilatation", pg_lock_for_lsm_offline_dilatation},
    {"pg_unlock_for_lsm_offline_dilatation", pg_unlock_for_lsm_offline_dilatation},
    /* lsmexpand */
    {"pgxc_clean_lsm_invalid_info", pgxc_clean_lsm_invalid_info},
    {"gs_clean_lsm_invalid_info", gs_clean_lsm_invalid_info},
    {"gs_lsm_stop_autocompaction", gs_lsm_stop_autocompaction},
    {"lsm_stop_autocompaction", lsm_stop_autocompaction},

    /* aio_scheduler */
    {"pg_clear_aio_resource_pool", pg_clear_aio_resource_pool},
    {"get_aio_resource_pool_stats", get_aio_resource_pool_stats},

    /* cudesckv */
    {"pg_cudesc_kv_get_disk_stat", pg_cudesc_kv_get_disk_stat},
    {"pg_cudesc_kv_get_obs_stat", pg_cudesc_kv_get_obs_stat},
    {"pgxc_dispatch_kv_vgroup", pgxc_dispatch_kv_vgroup},
    {"pg_end_dispatch_kv_vgroup", pg_end_dispatch_kv_vgroup},
    {"pg_set_kv_vgroup", pg_set_kv_vgroup},
    {"pg_attach_kv_vgroup", pg_attach_kv_vgroup},
    {"pg_detach_kv_vgroup", pg_detach_kv_vgroup},
    {"pgxc_sync_load_kvcache", pgxc_sync_load_kvcache},
    {"pg_sync_load_kvcache", pg_sync_load_kvcache},
    {"pgxc_lock_for_cudesc_changes", pgxc_lock_for_cudesc_changes},
    {"pgxc_unlock_for_cudesc_changes", pgxc_unlock_for_cudesc_changes},
    {"pgxc_lock_xact_cudesc_changes", pgxc_lock_xact_cudesc_changes},
    {"pgxc_lock_kv_write", pgxc_lock_kv_write},
    {"pgxc_unlock_kv_write", pgxc_unlock_kv_write},
    {"pg_cudesc_kv_do_checkpoint", pg_cudesc_kv_do_checkpoint},
    {"pg_cudesc_kv_destroy", pg_cudesc_kv_destroy},
    {"pg_cudesc_kv_get_ckpt_load_time", pg_cudesc_kv_get_ckpt_load_time},
    {"pg_cudesc_kv_set_option", pg_cudesc_kv_set_option},
    {"pg_cudesc_kv_get_option", pg_cudesc_kv_get_option},
    {"pg_cudesc_kv_manual_gc", pg_cudesc_kv_manual_gc},
    {"pg_cudesc_kv_get_status", pg_cudesc_kv_get_status},
    {"pg_cudesc_kv_set_datashare_expired_ms", pg_cudesc_kv_set_datashare_expired_ms},
    {"pg_cudesc_kv_reset", pg_cudesc_kv_reset},
    {"pg_resize_bucket_map", pg_resize_bucket_map},
    {"pg_offline_old_bucket_map", pg_offline_old_bucket_map},
    {"pg_stop_kv_background", pg_stop_kv_background},
    {"pg_start_kv_background", pg_start_kv_background},
    {"pg_clear_kv_vgroup", pg_clear_kv_vgroup},
    {"pg_cudesc_kv_set_nodegroup_query_csn", pg_cudesc_kv_set_nodegroup_query_csn},
    {"pg_cudesc_kv_set_nodegroup_upto_csn", pg_cudesc_kv_set_nodegroup_upto_csn},
    {"pg_cudesc_kv_set_nodegroup_ckpt_csn", pg_cudesc_kv_set_nodegroup_ckpt_csn},
    {"pgxc_get_cudesc_csn_vars", pgxc_get_cudesc_csn_vars},
    {"pg_cudesc_kv_set_nodegroup_apply_ckpt_duration", pg_cudesc_kv_set_nodegroup_apply_ckpt_duration},
    {"pg_cudesc_kv_show_iocount", pg_cudesc_kv_show_iocount},
    {"pg_cudesc_kv_show_buckets_status", pg_cudesc_kv_show_buckets_status},
    {"pg_cudesc_kv_show_time", pg_cudesc_kv_show_time},
    {"pg_cudesc_kv_show_option", pg_cudesc_kv_show_option},
    {"pg_cudesc_kv_show_resize_info", pg_cudesc_kv_show_resize_info},
    {"pg_cudesc_kv_show_rocksdb_stats", pg_cudesc_kv_show_rocksdb_stats},
    {"pg_cudesc_kv_clear_rocksdb_stats", pg_cudesc_kv_clear_rocksdb_stats},
    {"pg_cudesc_kv_show_rocksdb_sst_files_stats", pg_cudesc_kv_show_rocksdb_sst_files_stats},
    {"pgxc_cudesc_kv_drop", pgxc_cudesc_kv_drop},
    {"pg_cudesc_kv_drop", pg_cudesc_kv_drop},
    {"pg_cudesc_kv_stat_get_e2e_ckpt_time", pg_cudesc_kv_stat_get_e2e_ckpt_time},
    {"pg_cudesc_kv_stat_get_e2e_load_time", pg_cudesc_kv_stat_get_e2e_load_time},
    {"pgxc_cudesc_kv_do_checkpoint", pgxc_cudesc_kv_do_checkpoint},
    {"pgxc_cudesc_kv_record_ckpt_info", pgxc_cudesc_kv_record_ckpt_info},
    {"pg_cudesc_kv_tracepoint", pg_cudesc_kv_tracepoint},
    {"pg_cudesc_kv_get_lastgccsn", pg_cudesc_kv_get_lastgccsn},
    {"pg_cudesc_kv_wakeup_subscriber", pg_cudesc_kv_wakeup_subscriber},
    {"pgxc_group_add_ext_subscription", pgxc_group_add_ext_subscription},
    {"pg_cudesc_kv_set_vgroup_obs_meta", pg_cudesc_kv_set_vgroup_obs_meta},
    {"pgxc_datashare_show_ext_pub_relations", pgxc_datashare_show_ext_pub_relations},
    {"pg_cudesc_kv_clear_ext_dws_obs_meta", pg_cudesc_kv_clear_ext_dws_obs_meta},

    /* dist_fdw */
    {"dist_fdw_handler", dist_fdw_handler},
    {"dist_fdw_validator", dist_fdw_validator},
    /* functional_extension */
    {"extensions_available", pg_available_extensions},
    {"extensions_config_dump", pg_extension_config_dump},
    {"extensions_update_paths", pg_extension_update_paths},
    {"extensions_versions", pg_available_extension_versions},
    /* file_fdw */
    {"file_fdw_handler", file_fdw_handler},
    {"file_fdw_validator", file_fdw_validator},
    /* functional_file */
    {"file_files_du", pg_du_files},
    {"file_generate_file_crc", pg_generate_file_crc},
    {"file_get_residualfiles", pg_get_residualfiles},
    {"file_get_scan_residualfiles", pg_get_scan_residualfiles},
    {"file_is_residualfiles", pg_is_residualfiles},
    {"file_ls_dir", pg_ls_dir},
    {"tmpfile_ls_dir", pg_ls_tmpdir},
    {"cudf_ls_dir", pg_ls_cudf_dir},
    {"file_read_binary_file", pg_read_binary_file},
    {"file_read_binary_file_all", pg_read_binary_file_all},
    {"file_read_file", pg_read_file},
    {"file_read_file_all", pg_read_file_all},
    {"file_rm_residualfiles", pg_rm_residualfiles},
    {"file_rm_residualfiles_all", pg_rm_residualfiles_all},
    {"file_rm_scan_residualfiles_archive", pg_rm_scan_residualfiles_archive},
    {"file_scan_archive_residualfiles", pg_archive_scan_residualfiles},
    {"file_scan_residualfiles", pg_scan_residualfiles},
    {"file_stat_delayed_unlinks", pg_stat_delayed_unlinks},
    {"file_stat_pgxc_delayed_unlinks", pgxc_stat_delayed_unlinks},
    {"file_stat_invalid_obs_vfiles", pg_stat_invalid_obs_vfiles},
    {"file_stat_pgxc_invalid_obs_vfiles", pgxc_stat_invalid_obs_vfiles},
    {"file_stat_file", pg_stat_file},
    {"file_stat_file_recursive", pg_stat_file_recursive},
    {"file_verify_residualfiles", pg_verify_residualfiles},
    {"file_verify_residualfiles_all", pg_verify_residualfiles_all},
    /* gc_fdw */
    {"gc_fdw_handler", gc_fdw_handler},
    {"gc_fdw_validator", gc_fdw_validator},
    /* hdfs_fdw */
    {"hdfs_fdw_handler", hdfs_fdw_handler},
    {"hdfs_fdw_validator", hdfs_fdw_validator},
    /* functional_hudi */
    {"hudi_get_attall_intersect", GetAllSyncColumn},
    {"hudi_get_max_commit", hudi_get_max_commit},
    {"hudi_get_commit", hudi_get_commit},
    {"hudi_get_non_primary_record_intersect", GetSyncColumnWithoutPk},
    {"hudi_get_options", hudi_get_options},
    {"hudi_get_primary_key_list", GetPrimaryKeyColumn},
    {"hudi_get_relation_full_name", pg_get_relation_full_name},
    {"hudi_set_sync_commit", hudi_set_sync_commit},
    {"hudi_show_custom_settings", show_custom_settings},
    {"hudi_show_sync_state", hudi_show_sync_state},
    {"hudi_sync_task_submit", hudi_sync_task_submit},
    {"hudi_task_pause", PgTaskPause},
    {"hudi_task_remove", PgTaskRemove},
    {"hudi_task_reset_interval", PgTaskResetInterval},
    {"hudi_task_resume", PgTaskResume},
    {"hudi_task_show", PgTaskShow},
    {"pg_get_dws_bigdata_memory_info", pg_get_dws_bigdata_memory_info},
    {"hudi_get_sync_state_history_info", hudi_get_sync_state_history_info},
    {"intervaltonum", intervaltonum},
    /* functional_job */
    {"job_broken_state", broken_job_state},
    {"job_change", change_job},
    {"job_change_node", ChangeJobNode},
    {"job_change_owner", ChangeJobOwner},
    {"job_get_info", pg_get_job_info},
    {"job_get_running", pg_get_running_jobs},
    {"job_isubmit", isubmit_job},
    {"job_remove", remove_job},
    {"job_submit", submit_job},
    {"job_submit_node", submit_job_node},
    {"job_to_pgtask", partpolicy_pgjob_to_pgtask},
    {"job_update_jobs", syn_update_pg_jobs},
    {"job_update_next_date", update_next_date},
    {"job_update_what", update_what},
    /* functional_largeobject */
    {"lo_close", lo_close},
    {"lo_creat", lo_creat},
    {"lo_create", lo_create},
    {"lo_export", lo_export},
    {"lo_import", lo_import},
    {"lo_import_with_oid", lo_import_with_oid},
    {"lo_lseek", lo_lseek},
    {"lo_open", lo_open},
    {"lo_read", loread},
    {"lo_tell", lo_tell},
    {"lo_truncate", lo_truncate},
    {"lo_unlink", lo_unlink},
    {"lo_write", lowrite},
    /* log_fdw */
    {"log_fdw_handler", log_fdw_handler},
    {"log_fdw_validator", log_fdw_validator},
    /* functional_other */
    {"otherfunc_auto_refresh_hot_storage", auto_refresh_hot_storage},
    {"otherfunc_clean_region_info", pg_clean_region_info},
    {"otherfunc_ddlcomplete", WaitCurActiveDDLComplete},
    {"otherfunc_lifecycle_cold_data_number", pg_lifecycle_cold_data_number},
    {"otherfunc_lifecycle_cold_data_size", pg_lifecycle_cold_data_size},
    {"otherfunc_lifecycle_hot_data_number", pg_lifecycle_hot_data_number},
    {"otherfunc_lifecycle_hot_data_size", pg_lifecycle_hot_data_size},
    {"otherfunc_lifecycle_switchable_data_number", pg_lifecycle_switchable_data_number},
    {"otherfunc_lifecycle_switchable_data_size", pg_lifecycle_switchable_data_size},
    {"otherfunc_lifecycle_table_data_distribute", pg_lifecycle_table_data_distribute},
    {"otherfunc_obs_cold_refresh_time", pg_obs_cold_refresh_time},
    {"otherfunc_part_cold_storage_num", get_part_cold_storage_num},
    {"otherfunc_publication", pg_get_publication_tables},
    {"otherfunc_publishable", pg_relation_is_publishable},
    {"otherfunc_refresh_all_hot_storages", refresh_all_hot_storages},
    {"otherfunc_refresh_hot_storage", refresh_hot_storage},
    {"otherfunc_reload_single_cold_partition", reload_single_cold_partition},
    {"otherfunc_reload_all_cold_partition", reload_all_cold_partition},
    {"otherfunc_foreign_table_size", pg_foreign_table_size},
    /* operational_other */
    {"otherop_get_tsc_info", ShowTscInfoNew},
    {"otherop_memory_profiling", GetMemoryProfiling},
    {"otherop_show_tsc_info", ShowTscInfoExists},
    {"otherop_stack", gs_stack},
    {"otherop_test_tsc_info", TestTscInfo},
    /* plpgsql */
    {"plpgsql_call_handler", plpgsql_call_handler},
    {"plpgsql_inline_handler", plpgsql_inline_handler},
    {"plpgsql_validator", plpgsql_validator},
    /* plpython */
    {"PlpythonCallHandler", fake_plpython_call_handler},
    {"PlpythonInlineHandler", fake_plpython_inline_handler},
    {"PlpythonValidator", fake_plpython_validator},
    {"plpython2_call_handler", fake_plpython_call_handler},
    {"plpython2_inline_handler", fake_plpython_inline_handler},
    {"plpython2_validator", fake_plpython_validator},
    {"plpython3_call_handler", fake_plpython_call_handler},
    {"plpython3_inline_handler", fake_plpython_inline_handler},
    {"plpython3_validator", fake_plpython_validator},
    /* memory */
    {"dump_standard_chunk", pv_session_chunk_dump},
    {"print_standard_chunk_detail", pv_session_chunk_detail},
    {"print_gs_gsc_dbstat_info", gs_gsc_dbstat_info},
    {"clean_global_syscache", gs_gsc_clean},
    {"print_gs_lsc_dbstat_info", gs_lsc_dbstat_info},
    {"dump_shared_chunk", pg_shared_chunk_dump},
    {"print_shared_chunk_detail", pg_shared_chunk_detail},
    {"print_memory_profiling", gs_print_memory_profiling},
    /* iceberg */
    {"get_iceberg_snapshots_info", gs_iceberg_snapshots},
    {"get_iceberg_schemas_info", gs_iceberg_schemas},
    {"get_iceberg_partition_specs_info", gs_iceberg_partition_specs},
    {"get_iceberg_refs_info", gs_iceberg_refs},
    {"get_iceberg_manifests_info", gs_iceberg_manifests},
    {"get_iceberg_partitions_info", gs_iceberg_partitions},
    {"get_iceberg_manifest_entries_info", gs_iceberg_manifest_entries},
    {"get_iceberg_files_info", gs_iceberg_files},
    {"get_iceberg_history_info", gs_iceberg_history},
    {"get_iceberg_metadata_log_entries_info", gs_iceberg_metadata_log_entries},
    {"get_iceberg_pos_delete_files_info", gs_iceberg_pos_delete_files},
    /* other */
    {"raise_application_error", raise_application_error},
    {"rawtohex", rawtohex},
    {"regexp_substr", regexp_substr},
    /* operational_replication */
    {"replication_create_logical_slot", pg_create_logical_replication_slot},
    {"replication_create_physical_slot", pg_create_physical_replication_slot},
    {"replication_drop_slot", pg_drop_replication_slot},
    {"replication_get_data_senders", pg_stat_get_data_senders},
    {"replication_get_slots", pg_get_replication_slots},
    {"replication_logical_slot_get_binary_changes", pg_logical_slot_get_binary_changes},
    {"replication_logical_slot_get_changes", pg_logical_slot_get_changes},
    {"replication_logical_slot_peek_binary_changes", pg_logical_slot_peek_binary_changes},
    {"replication_logical_slot_peek_changes", pg_logical_slot_peek_changes},
    {"replication_replication_slot_advance", pg_replication_slot_advance},
    {"replication_wal_write", pgxc_stat_wal_write},
    {"replication_xlog_space", pg_stat_xlog_space},
    /* operation_restoration */
    {"restoration_data_sync_from_dummy_completion", pg_data_sync_from_dummy_completion},
    {"restoration_disable_delay_ddl_recycle", gs_roach_disable_delay_ddl_recycle},
    {"restoration_enable_delay_ddl_recycle", gs_roach_enable_delay_ddl_recycle},
    {"restoration_is_in_recovery", pg_is_in_recovery},
    {"restoration_is_xlog_replay_paused", pg_is_xlog_replay_paused},
    {"restoration_last_xact_replay_timestamp", pg_last_xact_replay_timestamp},
    {"restoration_last_xlog_receive_location", pg_last_xlog_receive_location},
    {"restoration_resume_bkp_flag", pg_resume_bkp_flag},
    {"restoration_stop_backup", gs_roach_stop_backup},
    {"restoration_switch_xlog", gs_roach_switch_xlog},
    {"restoration_xlog_replay_completion", pg_xlog_replay_completion},
    {"restoration_xlog_replay_pause", pg_xlog_replay_pause},
    {"restoration_xlog_replay_resume", pg_xlog_replay_resume},
    /* functional_signal */
    {"signal_reload_conf", pg_reload_conf},
    {"signal_rotate_logfile", pg_rotate_logfile},
    {"signal_wlm_jump_queue", pg_wlm_jump_queue},
    {"to_number", to_number},
    /* functional_vacuum */
    {"vacuum_auto_cn", pg_autovac_coordinator},
    {"vacuum_auto_status", pg_autovac_status},
    {"vacuum_auto_timeout", pg_autovac_timeout},
    {"vacuum_empty_file_num", get_col_empty_file_num},
    {"vacuum_file_info", get_col_file_vacuum_info},
    {"vacuum_file_info_all", get_all_col_file_vacuum_info},
    {"vacuum_file_info_force", get_col_file_vacuum_info_force},
    {"vacuum_file_info_force_all", get_all_col_file_vacuum_info_force},
    {"vacuum_fileclear_relation", vac_fileclear_relation},
    {"vacuum_rebuild_file_relation", col_rebuild_file_relation},
    {"vacuum_total_file_num", get_col_total_file_num},
    {"vacuum_set_hold_table_level_oldestxmin", gs_set_hold_table_level_oldestxmin},
    {"vacuum_unset_hold_table_level_oldestxmin", gs_unset_hold_table_level_oldestxmin},
    /* operational_xlog */
    {"xlog_display_one_lsn", pg_xlog_display_one_lsn},
    {"xlog_get_wal_speed", pg_get_wal_speed},
    {"xlog_get_xlog_stats", pg_get_xlog_stats},
    {"xlog_lsn_in", pg_lsn_in},
    {"xlog_pgxc_get_wal_speed", pgxc_get_wal_speed},
    {"xlog_pgxc_get_xlog_stats", pgxc_get_xlog_stats},
    {"xlog_xlogdump_lsn", pg_xlogdump_lsn},
    {"xlog_xlogdump_tablename", pg_xlogdump_tablename},
    {"xlog_xlogdump_xid", pg_xlogdump_xid},
    /* auto_partitition */
    {"timestamptz_autopart", timestamptz_autopart},
    /* os cache*/
    {"gs_table_oscache",gs_table_oscache},
    {"gs_table_freecache",gs_table_freecache},
    {"gs_file_freecache",gs_file_freecache},
    {"gs_filelist_freecache",gs_filelist_freecache},
};

static HTAB *CFuncHash = NULL;

/*
 * Indicate whether we should send role name and security context
 * from the current coordinator to other coordinators and datanodes.
 *
 * At present, it is used for fmgr_security_definer. 
 * SECURITY VERIFYR Specifies that the function will be executed with the permissions of the function's owner.
 * In the coordinator that currently accepts sql, the user context, including userid, switches to the function owner,
 * which is done in the fmgr_security_definer function. Other nodes in the cluster receive only queries in the function
 * and lack user context switching information. We should send the user context information to other nodes through a 
 * message. Therefore, we add a new type of message 'u' to send user context information. The 'u' message is assembled
 * and sent in PGXCNodeSendRoleName and received as a 'u' message in PostgresMain. In other nodes, when the 'u'
 * message is received, we store the user context information in g_remoteUserId and g_remoteSecContext, and switch the
 * user context information in exec_simple_query. This is because the entry for the query execution and permission
 * check is in exec_simple_query. In this way, we implement distributed user context switching.
 * g_securityDefinerDepth indicate how many levels deep into fmgr_security_definer we are.
 * if g_securityDefinerDepth != 0, it means we are in a fmgr_security_definer. Thus we should should send role name and
 * security context
 */
/* How many levels deep into fmgr_security_definer are we? */
THR_LOCAL int g_securityDefinerDepth = 0;

static void fmgr_info_cxt_security(Oid functionId, FmgrInfo *finfo, MemoryContext mcxt, bool ignore_security);
static void fmgr_info_C_lang(Oid functionId, FmgrInfo *finfo, HeapTuple procedureTuple);
static void fmgr_info_other_lang(Oid functionId, FmgrInfo *finfo, HeapTuple procedureTuple);
static CFuncHashTabEntry *lookup_C_func(HeapTuple procedureTuple);
static void record_C_func(HeapTuple procedureTuple, PGFunction user_fn, const Pg_finfo_record *inforec);
static Datum fmgr_oldstyle(PG_FUNCTION_ARGS);
Datum fmgr_security_definer(PG_FUNCTION_ARGS);

/*
 * Lookup routines for builtin-function table.  We can search by either Oid
 * or name, but search by Oid is much faster.
 */

const FmgrBuiltin *fmgr_isbuiltin(Oid id)
{
    const Builtin_func*  func = SearchBuiltinFuncByOid(id);
    if (func == NULL) {
        return NULL;
    } else {
        return (func->prolang != INTERNALlanguageId) ? NULL : (const FmgrBuiltin*)func;
    }
}

/*
 * Lookup a builtin by name.  Note there can be more than one entry in
 * the array with the same name, but they should all point to the same
 * routine.
 */
static const FmgrBuiltin *fmgr_lookupByName(const char *name)
{
    int i;

    for (i = 0; i < fmgr_nbuiltins; i++) {
        if (strcmp(name, fmgr_builtins[i].funcName) == 0) {
            return fmgr_builtins + i;
        }
    }

    return NULL;
}

/*
 * This routine fills a FmgrInfo struct, given the OID
 * of the function to be called.
 *
 * The caller's CurrentMemoryContext is used as the fn_mcxt of the info
 * struct; this means that any subsidiary data attached to the info struct
 * (either by fmgr_info itself, or later on by a function call handler)
 * will be allocated in that context.  The caller must ensure that this
 * context is at least as long-lived as the info struct itself.  This is
 * not a problem in typical cases where the info struct is on the stack or
 * in freshly-palloc'd space.  However, if one intends to store an info
 * struct in a long-lived table, it's better to use fmgr_info_cxt.
 */
void fmgr_info(Oid functionId, FmgrInfo *finfo)
{
    fmgr_info_cxt_security(functionId, finfo, CurrentMemoryContext, false);
}

/*
 * Fill a FmgrInfo struct, specifying a memory context in which its
 * subsidiary data should go.
 */
void fmgr_info_cxt(Oid functionId, FmgrInfo *finfo, MemoryContext mcxt)
{
    fmgr_info_cxt_security(functionId, finfo, mcxt, false);
}

static void SetFmgrInfo(Oid functionId, FmgrInfo *finfo, HeapTuple procedureTuple, bool ignore_security)
{
    Form_pg_proc procedureStruct = (Form_pg_proc)GETSTRUCT(procedureTuple);

    finfo->fn_nargs = procedureStruct->pronargs;
    finfo->fn_strict = procedureStruct->proisstrict;
    finfo->fn_retset = procedureStruct->proretset;
    finfo->fn_rettype = procedureStruct->prorettype;
    finfo->fn_languageId = procedureStruct->prolang;
    finfo->fn_volatile = procedureStruct->provolatile;


    /*
     * If it has prosecdef set, non-null proconfig, or if a plugin wants to
     * hook function entry/exit, use fmgr_security_definer call handler ---
     * unless we are being called again by fmgr_security_definer or
     * fmgr_info_other_lang.
     *
     * When using fmgr_security_definer, function stats tracking is always
     * disabled at the outer level, and instead we set the flag properly in
     * fmgr_security_definer's private flinfo and implement the tracking
     * inside fmgr_security_definer.  This loses the ability to charge the
     * overhead of fmgr_security_definer to the function, but gains the
     * ability to set the track_functions GUC as a local GUC parameter of an
     * interesting function and have the right things happen.
     */
    if (!ignore_security && (procedureStruct->prosecdef || !heap_attisnull(procedureTuple, Anum_pg_proc_proconfig) ||
        FmgrHookIsNeeded(functionId))) {
        bool isnull = false;
        Datum procFenced = SysCacheGetAttr(PROCOID, procedureTuple, Anum_pg_proc_fenced, &isnull);
        /* fmgr_security_definer invoke fmgr_info_cxt_security to initialize again */
        finfo->fn_fenced = !isnull && DatumGetBool(procFenced);
        finfo->fn_addr = fmgr_security_definer;
        finfo->fn_stats = TRACK_FUNC_ALL; /* ie, never track */
    } else {
        switch (finfo->fn_languageId) {
            case INTERNALlanguageId: {
                /*
                * For an ordinary builtin function, we should never get here
                * because the isbuiltin() search above will have succeeded.
                * However, if the user has done a CREATE FUNCTION to create an
                * alias for a builtin function, we can end up here.  In that case  * we have to look up the function by
                * name.  The name of the internal function is stored in prosrc (it doesn't have to be the same as the name
                * of the alias!)
                */
                bool isnull = false;
                Datum prosrcdatum = SysCacheGetAttr(PROCOID, procedureTuple, Anum_pg_proc_prosrc, &isnull);

                if (isnull) {
                    ereport("GS_208140034", ERROR,
                        (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE), errmsg("null prosrc")));
                }

                char *prosrc = TextDatumGetCString(prosrcdatum);
                const FmgrBuiltin *fbp = fmgr_lookupByName(prosrc);

                if (fbp == NULL) {
                    ereport("GS_208140035", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                        errmsg("internal function \"%s\" is not in internal lookup table", prosrc)));
                }

                pfree_ext(prosrc);
                /* Should we check that nargs, strict, retset match the table? */
                finfo->fn_addr = fbp->func;
                /* note this policy is also assumed in fast path above */
                finfo->fn_stats = TRACK_FUNC_ALL; /* ie, never track */
                break;
            }

            case ClanguageId:
                fmgr_info_C_lang(functionId, finfo, procedureTuple);
                finfo->fn_stats = TRACK_FUNC_PL; /* ie, track if ALL */
                break;

            case SQLlanguageId:
                finfo->fn_addr = fmgr_sql;
                finfo->fn_stats = TRACK_FUNC_PL; /* ie, track if ALL */
                break;

            default:
                fmgr_info_other_lang(functionId, finfo, procedureTuple);
                finfo->fn_stats = TRACK_FUNC_OFF; /* ie, track if not OFF */
                break;
        }
    }

}

/*
 * This one does the actual work.  ignore_security is ordinarily false
 * but is set to true when we need to avoid recursion.
 */
static void fmgr_info_cxt_security(Oid functionId, FmgrInfo *finfo, MemoryContext mcxt, bool ignore_security)
{
    /*
     * fn_oid *must* be filled in last.  Some code assumes that if fn_oid is
     * valid, the whole struct is valid.  Some FmgrInfo struct's do survive
     * elogs.
     */
    finfo->fn_oid = InvalidOid;
    finfo->fn_extra = NULL;
    finfo->fn_mcxt = mcxt;
    finfo->fn_expr = NULL; /* caller may set this later */
    finfo->fn_fenced = false;
    finfo->fnLibPath = NULL;

    const FmgrBuiltin *fbp = fmgr_isbuiltin(functionId);
    if (fbp != NULL) {
        /*
         * Fast path for builtin functions: don't bother consulting pg_proc
         */
        finfo->fn_nargs = fbp->nargs;
        finfo->fn_strict = fbp->strict;
        finfo->fn_retset = fbp->retset;
        finfo->fn_stats = TRACK_FUNC_ALL; /* ie, never track */
        finfo->fn_addr = fbp->func;
        finfo->fn_oid = functionId;
        finfo->fn_rettype = fbp->rettype;
        return;
    }

    /* Otherwise we need the pg_proc entry */
    HeapTuple procedureTuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(functionId));

    if (!HeapTupleIsValid(procedureTuple)) {
        ereport("GS_208200054", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_CACHE_LOOKUP_FAILED),
            errmsg("cache lookup failed for function %u", functionId)));
    }

    SetFmgrInfo(functionId, finfo, procedureTuple, ignore_security);

    finfo->fn_oid = functionId;
    ReleaseSysCache(procedureTuple);
}

/*
 * @Description: Get function address, plpgsql has been static linked now
 * instead of dynamically loaded, use this to avoid load plpgsql lib.
 * @in funcname: Function name.
 * @return: Function address.
 */
static PGFunction load_plpgsql_function(const char *funcname)
{
    PGFunction retval = NULL;

    auto searchFunc = PLPGSQL_FUNCTION_MAP.find(funcname);
    if (searchFunc != PLPGSQL_FUNCTION_MAP.end()) {
        retval = searchFunc->second;
    }

    return retval;
}

static char* GetProSrc(Oid functionId, const HeapTuple procedureTuple)
{
    bool isnull = false;
    Datum prosrcattr = SysCacheGetAttr(PROCOID, procedureTuple, Anum_pg_proc_prosrc, &isnull);

    if (isnull) {
        ereport("GS_208140036", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("null prosrc for C function %u", functionId)));
    }

    char *prosrcstring = TextDatumGetCString(prosrcattr);
    check_backend_env(prosrcstring);

    return prosrcstring;
}

static char* GetProBin(Oid functionId, const HeapTuple procedureTuple)
{
    bool isnull = false;
    Datum probinattr = SysCacheGetAttr(PROCOID, procedureTuple, Anum_pg_proc_probin, &isnull);

    if (isnull) {
        ereport("GS_208140127", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("null probin for C function %u", functionId)));
    }

    char *probinstring = TextDatumGetCString(probinattr);
    if (strncmp(probinstring, "$libdir/pg_plugin/", strlen("$libdir/pg_plugin/")) == 0 ||
        strncmp(probinstring, "$libdir/c_udf/", strlen("$libdir/c_udf/")) == 0) {
        /* Lock to this function, ensure is is not droped. */
        LockDatabaseObject(ProcedureRelationId, functionId, 0, AccessShareLock);
    }
    return probinstring;
}

/*
 * Special fmgr_info processing for C-language functions.  Note that
 * finfo->fn_oid is not valid yet.
 */
/*
 * @Description: Check if probin refers to a built-in C library that uses
 *   load_plpgsql_function() instead of load_external_function().
 * @in probinstring: Library path from pg_proc.
 * @return: True if built-in library.
 */
bool IsBuiltinCLibrary(const char *probinstring)
{
    return (strcmp(probinstring, "$libdir/plpgsql") == 0 ||
            strcmp(probinstring, "$libdir/dist_fdw") == 0 ||
            strcmp(probinstring, "$libdir/file_fdw") == 0 ||
            strcmp(probinstring, "$libdir/log_fdw") == 0 ||
            strcmp(probinstring, "$libdir/hdfs_fdw") == 0 ||
            strcmp(probinstring, "$libdir/postgres_fdw") == 0 ||
            strcmp(probinstring, "$libdir/sunset") == 0 ||
            strcmp(probinstring, "$libdir/plpython2") == 0 ||
            strcmp(probinstring, "$libdir/plpython3") == 0 ||
            strcmp(probinstring, "$libdir/pgvector") == 0);
}

/*
 * @Description: Load an external C function from the given library.
 *   In MetaService mode, expand $libdir first to avoid check_backend_env()
 *   rejecting the '$' character when the file is not locally available.
 * @in probinstring: Library path.
 * @in prosrcstring: Function symbol name.
 * @in procedureTuple: Heap tuple for caching.
 * @out user_fn: Loaded function address.
 * @out inforec: Function info record.
 */
static void LoadExternalCFunc(const char *probinstring, const char *prosrcstring,
    HeapTuple procedureTuple, PGFunction *user_fn, const Pg_finfo_record **inforec)
{
    if (g_enableMetaService && strncmp(probinstring, "$libdir/", strlen("$libdir/")) == 0) {
        /*
         * In MetaService mode, expand $libdir first. If the file is not locally
         * available (shared storage), we cannot load it in the backend process
         * directly — user-defined C functions should run in fenced mode (handled
         * above via RPCInitFencedUDFIfNeed). For system libraries, the file
         * should always exist locally.
         */
        char *expanded = expand_dynamic_library_name(probinstring);
        if (expanded != NULL && file_exists(expanded)) {
            CFunInfo funInfo = load_external_function(expanded, (char*)prosrcstring, true, false);
            *user_fn = funInfo.user_fn;
            *inforec = funInfo.inforec;
            record_C_func(procedureTuple, *user_fn, *inforec);
        } else {
            ereport("GS_216180110", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("C function library \"%s\" not found on local node", probinstring)));
        }
        pfree_ext(expanded);
    } else {
        CFunInfo funInfo = load_external_function(probinstring, (char*)prosrcstring, true, false);
        *user_fn = funInfo.user_fn;
        *inforec = funInfo.inforec;
        record_C_func(procedureTuple, *user_fn, *inforec);
    }
}

static void fmgr_info_C_lang(Oid functionId, FmgrInfo *finfo, HeapTuple procedureTuple)
{
    const char *prosrcstring = GetProSrc(functionId, procedureTuple);
    const char *probinstring = GetProBin(functionId, procedureTuple);

    AutoMutexLock libraryLock(&dlerror_lock);
    libraryLock.lock();

    if (RPCInitFencedUDFIfNeed(functionId, finfo, procedureTuple)) {
        pfree_ext(probinstring);
        pfree_ext(prosrcstring);
        libraryLock.unLock();
        return;
    }

    Pg_finfo_record default_inforec_1 = { 1 };
    const Pg_finfo_record *inforec = &default_inforec_1;
    PGFunction user_fn = NULL;

    CFuncHashTabEntry *hashentry = lookup_C_func(procedureTuple);
    if (hashentry != NULL) {
        user_fn = hashentry->user_fn;
        inforec = hashentry->inforec;
    } else if (strcmp(probinstring, "$libdir/plpgsql") && strcmp(probinstring, "$libdir/dist_fdw") &&
               strcmp(probinstring, "$libdir/file_fdw") && strcmp(probinstring, "$libdir/log_fdw") &&
               strcmp(probinstring, "$libdir/hdfs_fdw") && strcmp(probinstring, "$libdir/postgres_fdw") &&
               strcmp(probinstring, "$libdir/plpython3")) {
        LoadExternalCFunc(probinstring, prosrcstring, procedureTuple, &user_fn, &inforec);
    } else {
        /* These function define in system codes, their version must be 1. */
        user_fn = load_plpgsql_function(prosrcstring);
    }

    switch (inforec->api_version) {
        case 0:
        case 1:
            finfo->fn_addr = user_fn;
            break;
        default:
            ereport("GS_208140037", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNRECOGNIZED_NODE_TYPE),
                errmsg("unrecognized function API version: %d", inforec->api_version)));
            break;
    }

    pfree_ext(probinstring);
    pfree_ext(prosrcstring);
    libraryLock.unLock();
}

/*
 * Special fmgr_info processing for other-language functions.  Note
 * that finfo->fn_oid is not valid yet.
 */
static void fmgr_info_other_lang(Oid functionId, FmgrInfo *finfo, HeapTuple procedureTuple)
{
    Form_pg_proc procedureStruct = (Form_pg_proc)GETSTRUCT(procedureTuple);
    Oid language = procedureStruct->prolang;
    HeapTuple languageTuple;
    Form_pg_language languageStruct;
    FmgrInfo plfinfo;

    /*
     * We only support fenced java-udf now. For java-udf, finfo->fn_addr will be replaced by
     * RPCFencedUDF in RPCInitFencedUDFIfNeed, and return.
     */
    char* lname = get_language_name(language);
    if ((language == JavalanguageId || (strncmp(lname, "plpython3u", strlen("plpython3u")) == 0))
        && RPCInitFencedUDFIfNeed(functionId, finfo, procedureTuple)) {
        return;
    }

    languageTuple = SearchSysCache1(LANGOID, ObjectIdGetDatum(language));

    if (!HeapTupleIsValid(languageTuple)) {
        ereport("GS_208200096", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_CACHE_LOOKUP_FAILED),
            errmsg("cache lookup failed for language %u", functionId)));
    }

    languageStruct = (Form_pg_language)GETSTRUCT(languageTuple);

    /*
     * Look up the language's call handler function, ignoring any attributes
     * that would normally cause insertion of fmgr_security_definer.  We need
     * to get back a bare pointer to the actual C-language function.
     */
    fmgr_info_cxt_security(languageStruct->lanplcallfoid, &plfinfo, CurrentMemoryContext, true);
    finfo->fn_addr = plfinfo.fn_addr;

    /*
     * If lookup of the PL handler function produced nonnull fn_extra,
     * complain --- it must be an oldstyle function! We no longer support
     * oldstyle PL handlers.
     */
    if (plfinfo.fn_extra != NULL) {
        ereport("GS_208140038", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_INVALID_FUNCTION_DEFINITION),
            errmsg("language %u has old-style handler", language)));
    }

    ReleaseSysCache(languageTuple);
}

/*
 * Fetch and validate the information record for the given external function.
 * The function is specified by a handle for the containing library
 * (obtained from load_external_function) as well as the function name.
 *
 * If no info function exists for the given name, it is not an error.
 * Instead we return a default info record for a version-0 function.
 * We want to raise an error here only if the info function returns
 * something bogus.
 *
 * This function is broken out of fmgr_info_C_lang so that fmgr_c_validator
 * can validate the information record for a function not yet entered into
 * pg_proc.
 */
const Pg_finfo_record *fetch_finfo_record(void *filehandle, char *funcname, bool isValidate)
{
    char *infofuncname = NULL;
    PGFInfoFunction infofunc;
    const Pg_finfo_record *inforec = NULL;
    static THR_LOCAL Pg_finfo_record default_inforec = { 0 };
    errno_t rc;

    /* Compute name of info func */
    infofuncname = (char *)palloc(strlen(funcname) + 10);
    rc = strcpy_s(infofuncname, strlen(funcname) + 10, "pg_finfo_");
    securec_check(rc, "\0", "\0");

    rc = strcat_s(infofuncname, strlen(funcname) + 10, funcname);
    securec_check(rc, "\0", "\0");

    /* Try to look up the info function */
    infofunc = (PGFInfoFunction)lookup_external_function(filehandle, infofuncname);

    if (infofunc == NULL) {
        /*
         * Not found --- assume version 0
         * isValidate is TRUE only if calling comes from function fmgr_c_validator, and it indicates the SQL is DDL
         * (such as create) operation.
         * In version 0, DDL will cause warning, while DML(such as select) will not.
         */
        if (isValidate) {
            ereport("GS_208140039", WARNING, (errcode(ERRCODE_UNDEFINED_FUNCTION),
                errmsg("Function \"%s\" is not declared as PG_FUNCTION_INFO_V1()", funcname),
                errhint("SQL-callable C-functions recommends accompanying PG_FUNCTION_INFO_V1(%s).", funcname)));
        }
        pfree_ext(infofuncname);
        return &default_inforec;
    }

    /* Found, so call it */
    inforec = (*infofunc)();

    /* Validate result as best we can */
    if (inforec == NULL) {
        ereport("GS_208140040", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("null result from info function \"%s\"", infofuncname)));
    }

    switch (inforec->api_version) {
        case 1:
            /* OK, no additional fields to validate */
            break;

        default:
            ereport("GS_208140041", ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(
                "unrecognized API version %d reported by info function \"%s\"", inforec->api_version, infofuncname)));
            break;
    }

    pfree_ext(infofuncname);
    return inforec;
}


/* -------------------------------------------------------------------------
 * Routines for caching lookup information for external C functions.
 *
 * The routines in dfmgr.c are relatively slow, so we try to avoid running
 * them more than once per external function per session.  We use a hash table
 * with the function OID as the lookup key.
 * -------------------------------------------------------------------------
 */

/*
 * lookup_C_func: try to find a C function in the hash table
 *
 * If an entry exists and is up to date, return it; else return NULL
 */
static CFuncHashTabEntry *lookup_C_func(HeapTuple procedureTuple)
{
    Oid fn_oid = HeapTupleGetOid(procedureTuple);
    CFuncHashTabEntry *entry = NULL;

    if (CFuncHash == NULL) {
        return NULL; /* no table yet */
    }

    entry = (CFuncHashTabEntry *)hash_search(CFuncHash, &fn_oid, HASH_FIND, NULL);

    if (entry == NULL) {
        return NULL; /* no such entry */
    }

    if (entry->fn_xmin == HeapTupleGetRawXmin(procedureTuple) &&
        ItemPointerEquals(&entry->fn_tid, &procedureTuple->t_self)) {
        return entry; /* OK */
    }

    return NULL; /* entry is out of date */
}

/*
 * record_C_func: enter (or update) info about a C function in the hash table
 */
static void record_C_func(HeapTuple procedureTuple, PGFunction user_fn, const Pg_finfo_record *inforec)
{
    Oid fn_oid = HeapTupleGetOid(procedureTuple);
    CFuncHashTabEntry *entry = NULL;
    bool found = false;

    /* Create the hash table if it doesn't exist yet */
    if (CFuncHash == NULL) {
        HASHCTL hash_ctl;

        errno_t rc = memset_s(&hash_ctl, sizeof(hash_ctl), 0, sizeof(hash_ctl));
        securec_check(rc, "\0", "\0");
        hash_ctl.keysize = sizeof(Oid);
        hash_ctl.entrysize = sizeof(CFuncHashTabEntry);
        hash_ctl.hash = oid_hash;

        /*
         * This hash table should be process visible.
         * Use process MemoryContext.
         */
        hash_ctl.hcxt = ProcessMemoryContext;
        CFuncHash = hash_create("CFuncHash", 100, &hash_ctl, HASH_ELEM | HASH_FUNCTION | HASH_SHRCTX);
    }

    entry = (CFuncHashTabEntry *)hash_search(CFuncHash, &fn_oid, HASH_ENTER, &found);
    /* OID is already filled in */
    entry->fn_xmin = HeapTupleGetRawXmin(procedureTuple);
    entry->fn_tid = procedureTuple->t_self;
    entry->user_fn = user_fn;
    entry->inforec = inforec;
}

/*
 * clear_external_function_hash: remove entries for a library being closed
 *
 * Presently we just zap the entire hash table, but later it might be worth
 * the effort to remove only the entries associated with the given handle.
 */
void clear_external_function_hash(void *filehandle)
{
    if (CFuncHash != NULL) {
        hash_destroy(CFuncHash);
    }

    CFuncHash = NULL;
}


/*
 * Copy an FmgrInfo struct
 *
 * This is inherently somewhat bogus since we can't reliably duplicate
 * language-dependent subsidiary info.  We cheat by zeroing fn_extra,
 * instead, meaning that subsidiary info will have to be recomputed.
 */
void fmgr_info_copy(FmgrInfo *dstinfo, FmgrInfo *srcinfo, MemoryContext destcxt)
{
    if (dstinfo == NULL || srcinfo == NULL) {
        return;
    }

    errno_t rc = memcpy_s(dstinfo, sizeof(FmgrInfo), srcinfo, sizeof(FmgrInfo));
    securec_check(rc, "\0", "\0");

    dstinfo->fn_mcxt = destcxt;

    if (dstinfo->fn_addr == fmgr_oldstyle) {
        /* For oldstyle functions we must copy fn_extra */
        Oldstyle_fnextra *fnextra = NULL;

        fnextra = (Oldstyle_fnextra *)MemoryContextAlloc(destcxt, sizeof(Oldstyle_fnextra));
        rc = memcpy_s(fnextra, sizeof(Oldstyle_fnextra), srcinfo->fn_extra, sizeof(Oldstyle_fnextra));
        securec_check(rc, "\0", "\0");
        dstinfo->fn_extra = (void *)fnextra;
    } else {
        dstinfo->fn_extra = NULL;
    }
}


/*
 * Specialized lookup routine for fmgr_internal_validator: given the alleged
 * name of an internal function, return the OID of the function.
 * If the name is not recognized, return InvalidOid.
 */
Oid fmgr_internal_function(const char *proname)
{
    const FmgrBuiltin *fbp = fmgr_lookupByName(proname);

    if (fbp == NULL) {
        return InvalidOid;
    }

    return fbp->foid;
}


/*
 * Handler for old-style "C" language functions
 */
static Datum fmgr_oldstyle(PG_FUNCTION_ARGS)
{
    Oldstyle_fnextra *fnextra = NULL;
    int n_arguments = fcinfo->nargs;
    int i;
    bool isnull = false;
    func_ptr user_fn;
    char *returnValue = NULL;

    if (fcinfo->flinfo == NULL || fcinfo->flinfo->fn_extra == NULL) {
        ereport("GS_208140042", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("fmgr_oldstyle received NULL pointer")));
    }

    fnextra = (Oldstyle_fnextra *)fcinfo->flinfo->fn_extra;

    /*
     * Result is NULL if any argument is NULL, but we still call the function
     * (peculiar, but that's the way it worked before, and after all this is a
     * backwards-compatibility wrapper).  Note, however, that we'll never get
     * here with NULL arguments if the function is marked strict.
     *
     * We also need to detoast any TOAST-ed inputs, since it's unlikely that
     * an old-style function knows about TOASTing.
     */
    isnull = false;

    for (i = 0; i < n_arguments; i++) {
        if (PG_ARGISNULL(i)) {
            isnull = true;
        } else if (fnextra->arg_toastable[i]) {
            fcinfo->arg[i] = PointerGetDatum(PG_DETOAST_DATUM(fcinfo->arg[i]));
        }
    }

    fcinfo->isnull = isnull;

    user_fn = fnextra->func;

    switch (n_arguments) {
        case 0:
            returnValue = (char *)(*user_fn)();
            break;

        case 1:

            /*
             * nullvalue() used to use isNull to check if arg is NULL; perhaps
             * there are other functions still out there that also rely on
             * this undocumented hack?
             */
            {
                func_ptr_pp fn_p = (func_ptr_pp)user_fn;
                returnValue = (char *)(*fn_p)(fcinfo->arg[0], &fcinfo->isnull);
            }
            break;

        case 2: {
            func_ptr_p2 fn_p = (func_ptr_p2)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1]);
        } break;

        case 3: {
            func_ptr_p3 fn_p = (func_ptr_p3)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2]);
        } break;

        case 4: {
            func_ptr_p4 fn_p = (func_ptr_p4)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3]);
        } break;

        case 5: {
            func_ptr_p5 fn_p = (func_ptr_p5)user_fn;
            returnValue =
                (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3], fcinfo->arg[4]);
        } break;

        case 6: {
            func_ptr_p6 fn_p = (func_ptr_p6)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5]);
        } break;

        case 7: {
            func_ptr_p7 fn_p = (func_ptr_p7)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6]);
        } break;

        case 8: {
            func_ptr_p8 fn_p = (func_ptr_p8)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7]);
        } break;

        case 9: {
            func_ptr_p9 fn_p = (func_ptr_p9)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8]);
        } break;

        case 10: {
            func_ptr_p10 fn_p = (func_ptr_p10)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9]);
        } break;

        case 11: {
            func_ptr_p11 fn_p = (func_ptr_p11)user_fn;
            returnValue =
                (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3], fcinfo->arg[4],
                fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9], fcinfo->arg[10]);
        } break;

        case 12: {
            func_ptr_p12 fn_p = (func_ptr_p12)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9],
                fcinfo->arg[10], fcinfo->arg[11]);
        } break;

        case 13: {
            func_ptr_p13 fn_p = (func_ptr_p13)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9],
                fcinfo->arg[10], fcinfo->arg[11], fcinfo->arg[12]);
        } break;

        case 14: {
            func_ptr_p14 fn_p = (func_ptr_p14)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9],
                fcinfo->arg[10], fcinfo->arg[11], fcinfo->arg[12], fcinfo->arg[13]);
        } break;

        case 15: {
            func_ptr_p15 fn_p = (func_ptr_p15)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9],
                fcinfo->arg[10], fcinfo->arg[11], fcinfo->arg[12], fcinfo->arg[13], fcinfo->arg[14]);
        } break;

        case 16: {
            func_ptr_p16 fn_p = (func_ptr_p16)user_fn;
            returnValue = (char *)(*fn_p)(fcinfo->arg[0], fcinfo->arg[1], fcinfo->arg[2], fcinfo->arg[3],
                fcinfo->arg[4], fcinfo->arg[5], fcinfo->arg[6], fcinfo->arg[7], fcinfo->arg[8], fcinfo->arg[9],
                fcinfo->arg[10], fcinfo->arg[11], fcinfo->arg[12], fcinfo->arg[13], fcinfo->arg[14], fcinfo->arg[15]);
        } break;

        default:

            /*
             * Increasing FUNC_MAX_ARGS doesn't automatically add cases to the
             * above code, so mention the actual value in this error not
             * FUNC_MAX_ARGS.  You could add cases to the above if you needed
             * to support old-style functions with many arguments, but making
             * 'em be new-style is probably a better idea.
             */
            ereport("GS_208140043", ERROR, (errcode(ERRCODE_TOO_MANY_ARGUMENTS), errmsg(
                "function %u has too many arguments (%d, maximum is %d)", fcinfo->flinfo->fn_oid, n_arguments, 16)));
            returnValue = NULL; /* keep compiler quiet */
            break;
    }

    return PointerGetDatum(returnValue);
}


/*
 * Support for security-definer and proconfig-using functions.  We support
 * both of these features using the same call handler, because they are
 * often used together and it would be inefficient (as well as notationally
 * messy) to have two levels of call handler involved.
 */
struct fmgr_security_definer_cache {
    FmgrInfo flinfo;      /* lookup info for target function */
    Oid userid;           /* userid to set, or InvalidOid */
    ArrayType *proconfig; /* GUC values to set, or NULL */
    Datum arg;            /* passthrough argument for plugin modules */
};

static fmgr_security_definer_cache *GetFmgrSecurityDefiner(FunctionCallInfo fcinfo)
{
    fmgr_security_definer_cache *fcache =
        (fmgr_security_definer_cache *)MemoryContextAllocZero(fcinfo->flinfo->fn_mcxt, sizeof(*fcache));

    fcache->flinfo.vec_fn_addr = fcinfo->flinfo->vec_fn_addr;
    fmgr_info_cxt_security(fcinfo->flinfo->fn_oid, &fcache->flinfo, fcinfo->flinfo->fn_mcxt, true);
    fcache->flinfo.vec_fn_addr = NULL;
    fcache->flinfo.fn_expr = fcinfo->flinfo->fn_expr;

    HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(fcinfo->flinfo->fn_oid));

    if (!HeapTupleIsValid(tuple)) {
        ereport("GS_208200097", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_CACHE_LOOKUP_FAILED),
            errmsg("cache lookup failed for function %u", fcinfo->flinfo->fn_oid)));
    }

    Form_pg_proc procedureStruct = (Form_pg_proc)GETSTRUCT(tuple);

    if (procedureStruct->prosecdef) {
        fcache->userid = procedureStruct->proowner;
    }

    bool isnull = false;
    Datum datum = SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_proconfig, &isnull);

    if (!isnull) {
        MemoryContext oldcxt = MemoryContextSwitchTo(fcinfo->flinfo->fn_mcxt);
        fcache->proconfig = DatumGetArrayTypePCopy(datum);
        MemoryContextSwitchTo(oldcxt);
    }

    ReleaseSysCache(tuple);
    return fcache;
}

/*
 * Function handler for security-definer/proconfig/plugin-hooked functions.
 * We extract the OID of the actual function and do a fmgr lookup again.
 * Then we fetch the pg_proc row and copy the owner ID and proconfig fields.
 * (All this info is cached for the duration of the current query.)
 * To execute a call, we temporarily replace the flinfo with the cached
 * and looked-up one, while keeping the outer fcinfo (which contains all
 * the actual arguments, etc.) intact.  This is not re-entrant, but then
 * the fcinfo itself can't be used re-entrantly anyway.
 */
Datum fmgr_security_definer(PG_FUNCTION_ARGS)
{
    if (!fcinfo->flinfo->fn_extra) {
        fcinfo->flinfo->fn_extra = GetFmgrSecurityDefiner(fcinfo);
    }

    fmgr_security_definer_cache *volatile fcache = (fmgr_security_definer_cache *)fcinfo->flinfo->fn_extra;

    /* GetUserIdAndSecContext is cheap enough that no harm in a wasted call */
    Oid saveUserid;
    uint32 saveSecContext;
    GetUserIdAndSecContext(&saveUserid, &saveSecContext);

    /* Determine whether need a new GUC nesting level */
    volatile int save_nestlevel = (fcache->proconfig != NULL) ? NewGUCNestLevel() : 0;

    g_securityDefinerDepth++;
    CheckAndSetUserContext(OidIsValid(fcache->userid), fcache->userid, saveSecContext | SECURITY_LOCAL_USERID_CHANGE);

    if (fcache->proconfig != NULL) {
        ProcessGUCArray(fcache->proconfig, (superuser() ? PGC_SUSET : PGC_USERSET), PGC_S_SESSION, GUC_ACTION_SAVE);
    }

    /* function manager hook */
    if (fmgr_hook) {
        (*fmgr_hook)(FHET_START, &fcache->flinfo, &fcache->arg);
    }

    /*
     * We don't need to restore GUC or userid settings on error, because the
     * ensuing xact or subxact abort will do that.  The PG_TRY block is only
     * needed to clean up the flinfo link.
     */
    FmgrInfo *save_flinfo = fcinfo->flinfo;

    Datum result = (Datum)0;
    PG_TRY();
    {
        PgStat_FunctionCallUsage fcusage;
        fcinfo->flinfo = &fcache->flinfo;

        /* See notes in fmgr_info_cxt_security */
        pgstat_init_function_usage(fcinfo, &fcusage);

        result = FunctionCallInvoke(fcinfo);

        /*
         * We could be calling either a regular or a set-returning function,
         * so we have to test to see what finalize flag to use.
         */
        pgstat_end_function_usage(&fcusage, (fcinfo->resultinfo == NULL || !IsA(fcinfo->resultinfo, ReturnSetInfo) ||
            ((ReturnSetInfo *)fcinfo->resultinfo)->isDone != ExprMultipleResult));
    }
    PG_CATCH();
    {
        fcinfo->flinfo = save_flinfo;
        g_securityDefinerDepth--;

        if (fmgr_hook) {
            (*fmgr_hook)(FHET_ABORT, &fcache->flinfo, &fcache->arg);
        }

        PG_RE_THROW();
    }
    PG_END_TRY();

    fcinfo->flinfo = save_flinfo;

    if (fcache->proconfig != NULL) {
        AtEOXact_GUC(true, save_nestlevel);
    }

    g_securityDefinerDepth--;
    CheckAndSetUserContext(OidIsValid(fcache->userid), saveUserid, saveSecContext);

    if (fmgr_hook) {
        (*fmgr_hook)(FHET_END, &fcache->flinfo, &fcache->arg);
    }

    return result;
}

/*
 * @Description: init function arg and argnull
 * @in fcinfo - function info
 * @in arg1-arg9 - function argument
 * @return -void
 */
template <int nargs>
static void init_fcinfo(FunctionCallInfoData *fcinfo, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7, Datum arg8, Datum arg9)
{
    if (nargs >= 5) {
        fcinfo->arg[0] = arg1;
        fcinfo->arg[1] = arg2;
        fcinfo->arg[2] = arg3;
        fcinfo->arg[3] = arg4;
        fcinfo->arg[4] = arg5;
        fcinfo->argnull[0] = false;
        fcinfo->argnull[1] = false;
        fcinfo->argnull[2] = false;
        fcinfo->argnull[3] = false;
        fcinfo->argnull[4] = false;
    }

    if (nargs >= 6) {
        fcinfo->arg[5] = arg6;
        fcinfo->argnull[5] = false;
    }

    if (nargs >= 7) {
        fcinfo->arg[6] = arg7;
        fcinfo->argnull[6] = false;
    }

    if (nargs >= 8) {
        fcinfo->arg[7] = arg8;
        fcinfo->argnull[7] = false;
    }

    if (nargs >= 9) {
        fcinfo->arg[8] = arg9;
        fcinfo->argnull[8] = false;
    }
}


/* -------------------------------------------------------------------------
 * Support routines for callers of fmgr-compatible functions
 * -------------------------------------------------------------------------
 */

/*
 * These are for invocation of a specifically named function with a
 * directly-computed parameter list.  Note that neither arguments nor result
 * are allowed to be NULL.  Also, the function cannot be one that needs to
 * look at FmgrInfo, since there won't be any.
 */
Datum DirectFunctionCall1Coll(PGFunction func, Oid collation, Datum arg1)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 1, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.argnull[0] = false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall2Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 2, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall3Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 3, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall3CollWithNull(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 3, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.argnull[0] = DatumGetPointer(arg1) == NULL ? true : false;
    fcinfo.argnull[1] = DatumGetPointer(arg2) == NULL ? true : false;
    fcinfo.argnull[2] = DatumGetPointer(arg3) == NULL ? true : false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall4Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 4, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.arg[3] = arg4;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;
    fcinfo.argnull[3] = false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall5Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4,
    Datum arg5)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 5, collation, NULL, NULL);

    init_fcinfo<5>(&fcinfo, arg1, arg2, arg3, arg4, arg5, 0, 0, 0, 0);

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall6Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4,
    Datum arg5, Datum arg6)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 6, collation, NULL, NULL);

    init_fcinfo<6>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, 0, 0, 0);

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall7Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4,
    Datum arg5, Datum arg6, Datum arg7)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 7, collation, NULL, NULL);

    init_fcinfo<7>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, 0, 0);

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall8Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4,
    Datum arg5, Datum arg6, Datum arg7, Datum arg8)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 8, collation, NULL, NULL);

    init_fcinfo<8>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, 0);

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum DirectFunctionCall9Coll(PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4,
    Datum arg5, Datum arg6, Datum arg7, Datum arg8, Datum arg9)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, NULL, 9, collation, NULL, NULL);

    init_fcinfo<9>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9);

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}

Datum CallerFInfoFunctionCall2(PGFunction func, FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2)
{
    FunctionCallInfoData fcinfo;
    Datum		result;

    InitFunctionCallInfoData(fcinfo, flinfo, 2, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;

    result = (*func)(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200055", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function returned NULL")));
    }

    return result;
}


/*
 * These are for invocation of a previously-looked-up function with a
 * directly-computed parameter list.  Note that neither arguments nor result
 * are allowed to be NULL.
 */
Datum
FunctionCall0Coll(FmgrInfo *flinfo, Oid collation)
{
	FunctionCallInfoData fcinfo;
	Datum		result;

	InitFunctionCallInfoData(fcinfo, flinfo, 0, collation, NULL, NULL);

	result = FunctionCallInvoke(&fcinfo);

	/* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }
    return result;
}

Datum FunctionCall1Coll(FmgrInfo *flinfo, Oid collation, Datum arg1)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 1, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.argnull[0] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }
    return result;
}

Datum FunctionCall2Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2)
{
    /*
     * XXX if you change this routine, see also the inlined version in
     * utils/sort/tuplesort.c!
     */
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 2, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;

    result = FunctionCallInvoke(&fcinfo);
    
    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall3Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 3, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall4Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 4, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.arg[3] = arg4;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;
    fcinfo.argnull[3] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall5Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 5, collation, NULL, NULL);

    init_fcinfo<5>(&fcinfo, arg1, arg2, arg3, arg4, arg5, 0, 0, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall6Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 6, collation, NULL, NULL);

    init_fcinfo<6>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, 0, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall7Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 7, collation, NULL, NULL);

    init_fcinfo<7>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall8Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7, Datum arg8)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 8, collation, NULL, NULL);

    init_fcinfo<8>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}

Datum FunctionCall9Coll(FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7, Datum arg8, Datum arg9)
{
    FunctionCallInfoData fcinfo;
    Datum result;

    InitFunctionCallInfoData(fcinfo, flinfo, 9, collation, NULL, NULL);

    init_fcinfo<9>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", fcinfo.flinfo->fn_oid)));
    }

    return result;
}


/*
 * These are for invocation of a function identified by OID with a
 * directly-computed parameter list.  Note that neither arguments nor result
 * are allowed to be NULL.  These are essentially fmgr_info() followed
 * by FunctionCallN().  If the same function is to be invoked repeatedly,
 * do the fmgr_info() once and then use FunctionCallN().
 */
Datum OidFunctionCall0Coll(Oid functionId, Oid collation)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 0, collation, NULL, NULL);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall1Coll(Oid functionId, Oid collation, Datum arg1)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 1, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.argnull[0] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall2Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 2, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall3Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 3, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall4Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 4, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.arg[3] = arg4;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;
    fcinfo.argnull[3] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall5Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 5, collation, NULL, NULL);

    init_fcinfo<5>(&fcinfo, arg1, arg2, arg3, arg4, arg5, 0, 0, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall6Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 6, collation, NULL, NULL);

    init_fcinfo<6>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, 0, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall7Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 7, collation, NULL, NULL);

    init_fcinfo<7>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, 0, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall8Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7, Datum arg8)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 8, collation, NULL, NULL);

    init_fcinfo<8>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, 0);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}

Datum OidFunctionCall9Coll(Oid functionId, Oid collation, Datum arg1, Datum arg2, Datum arg3, Datum arg4, Datum arg5,
    Datum arg6, Datum arg7, Datum arg8, Datum arg9)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    Datum result;

    fmgr_info(functionId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, 9, collation, NULL, NULL);

    init_fcinfo<9>(&fcinfo, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9);

    result = FunctionCallInvoke(&fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return result;
}


/*
 * Special cases for convenient invocation of datatype I/O functions.
 */

/*
 * Call a previously-looked-up datatype input function.
 *
 * "str" may be NULL to indicate we are reading a NULL.  In this case
 * the caller should assume the result is NULL, but we'll call the input
 * function anyway if it's not strict.  So this is almost but not quite
 * the same as FunctionCall3.
 *
 * One important difference from the bare function call is that we will
 * push any active SPI context, allowing SPI-using I/O functions to be
 * called from other SPI functions without extra notation.  This is a hack,
 * but the alternative of expecting all SPI functions to do SPI_push/SPI_pop
 * around I/O calls seems worse.
 */
Datum InputFunctionCall(FmgrInfo *flinfo, char *str, Oid typioparam, int32 typmod)
{
    FunctionCallInfoData fcinfo;
    Datum result;
    bool pushed = false;

    if (str == NULL && FUNCTION_IS_STRICT(flinfo)) {
        return (Datum)0; /* just return null result */
    }

    pushed = SPI_push_conditional();

    InitFunctionCallInfoData(fcinfo, flinfo, 3, InvalidOid, NULL, NULL);

    fcinfo.arg[0] = CStringGetDatum(str);
    fcinfo.arg[1] = ObjectIdGetDatum(typioparam);
    fcinfo.arg[2] = Int32GetDatum(typmod);
    fcinfo.argnull[0] = (str == NULL);
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Should get null result if and only if str is NULL */
    if (str == NULL) {
        if (!fcinfo.isnull) {
            ereport("GS_208140044", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("input function %u returned non-NULL", fcinfo.flinfo->fn_oid)));
        }
    } else {
        if (fcinfo.isnull) {
            ereport("GS_208140045", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("input function %u returned NULL", fcinfo.flinfo->fn_oid)));
        }
    }

    SPI_pop_conditional(pushed);

    return result;
}

Datum InputFunctionCallForHive(FmgrInfo *flinfo, char *str, Oid typioparam, int32 typmod, bool *isNull)
{
    FunctionCallInfoData fcinfo;
    Datum result;
    bool pushed = false;

    if (str == NULL && FUNCTION_IS_STRICT(flinfo)) {
        return (Datum)0; /* just return null result */
    }

    pushed = SPI_push_conditional();

    InitFunctionCallInfoData(fcinfo, flinfo, 3, InvalidOid, NULL, NULL);

    fcinfo.arg[0] = CStringGetDatum(str);
    fcinfo.arg[1] = ObjectIdGetDatum(typioparam);
    fcinfo.arg[2] = Int32GetDatum(typmod);
    fcinfo.argnull[0] = (str == NULL);
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Should get null result if and only if str is NULL */
    if (str == NULL) {
        if (!fcinfo.isnull) {
            ereport("GS_208140044", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("input function %u returned non-NULL", fcinfo.flinfo->fn_oid)));
        }
    } else {
        if (fcinfo.isnull) {
            if (!g_isHiveEmptyStrToNull){
                ereport("GS_208140045", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                    errmsg("input function %u returned NULL", fcinfo.flinfo->fn_oid)));
            } else {
                *isNull = true;
            }
        }
    }

    SPI_pop_conditional(pushed);

    return result;
}

/*
 * @Description: input function call for date type
 * @IN/OUT flinfo: function call info
 * @IN/OUT str: input string
 * @IN/OUT typioparam: type oid
 * @IN/OUT typmod: type mode
 * @IN/OUT date_time_fmt: date time format
 * @Return: data type datum
 * @See also:
 */
Datum InputFunctionCallForDateType(FmgrInfo *flinfo, char *str, Oid typioparam, int32 typmod, char *date_time_fmt)
{
    FunctionCallInfoData fcinfo;
    Datum result;
    bool pushed = false;

    if (str == NULL && FUNCTION_IS_STRICT(flinfo)) {
        return (Datum)0; /* just return null result */
    }

    pushed = SPI_push_conditional();

    InitFunctionCallInfoData(fcinfo, flinfo, 4, InvalidOid, NULL, NULL);

    fcinfo.arg[0] = CStringGetDatum(str);
    fcinfo.arg[1] = ObjectIdGetDatum(typioparam);
    fcinfo.arg[2] = Int32GetDatum(typmod);
    fcinfo.arg[3] = CStringGetDatum(date_time_fmt);

    fcinfo.argnull[0] = (str == NULL);
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;
    fcinfo.argnull[3] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Should get null result if and only if str is NULL */
    if (str == NULL) {
        if (!fcinfo.isnull) {
            ereport("GS_208140044", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("input function %u returned non-NULL", fcinfo.flinfo->fn_oid)));
        }
    } else {
        if (fcinfo.isnull) {
            ereport("GS_208140045", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
                errmsg("input function %u returned NULL", fcinfo.flinfo->fn_oid)));
        }
    }

    SPI_pop_conditional(pushed);

    return result;
}

/*
 * Call a previously-looked-up datatype output function.
 *
 * Do not call this on NULL datums.
 *
 * This is almost just window dressing for FunctionCall1, but it includes
 * SPI context pushing for the same reasons as InputFunctionCall.
 */
char *OutputFunctionCall(FmgrInfo *flinfo, Datum val)
{
    char *result = NULL;
    bool pushed = false;

    pushed = SPI_push_conditional();

    result = DatumGetCString(FunctionCall1(flinfo, val));

    SPI_pop_conditional(pushed);

    return result;
}

/*
 * Call a previously-looked-up datatype binary-input function.
 *
 * "buf" may be NULL to indicate we are reading a NULL.  In this case
 * the caller should assume the result is NULL, but we'll call the receive
 * function anyway if it's not strict.  So this is almost but not quite
 * the same as FunctionCall3.  Also, this includes SPI context pushing for
 * the same reasons as InputFunctionCall.
 */
Datum ReceiveFunctionCall(FmgrInfo *flinfo, StringInfo buf, Oid typioparam, int32 typmod)
{
    FunctionCallInfoData fcinfo;
    Datum result;
    bool pushed = false;

    if (buf == NULL && FUNCTION_IS_STRICT(flinfo)) {
        return (Datum)0; /* just return null result */
    }

    pushed = SPI_push_conditional();

    InitFunctionCallInfoData(fcinfo, flinfo, 3, InvalidOid, NULL, NULL);

    fcinfo.arg[0] = PointerGetDatum(buf);
    fcinfo.arg[1] = ObjectIdGetDatum(typioparam);
    fcinfo.arg[2] = Int32GetDatum(typmod);
    fcinfo.argnull[0] = (buf == NULL);
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = FunctionCallInvoke(&fcinfo);

    /* Should get null result if and only if buf is NULL */
    if (buf == NULL) {
        if (!fcinfo.isnull) {
            ereport("GS_208140046", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                errmsg("receive function %u returned non-NULL", fcinfo.flinfo->fn_oid)));
        }
    } else {
        if (fcinfo.isnull) {
            ereport("GS_208140047", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_DATA_EXCEPTION),
                errmsg("receive function %u returned NULL", fcinfo.flinfo->fn_oid)));
        }
    }

    SPI_pop_conditional(pushed);

    return result;
}

/*
 * Call a previously-looked-up datatype binary-output function.
 *
 * Do not call this on NULL datums.
 *
 * This is little more than window dressing for FunctionCall1, but it does
 * guarantee a non-toasted result, which strictly speaking the underlying
 * function doesn't.  Also, this includes SPI context pushing for the same
 * reasons as InputFunctionCall.
 */
bytea *SendFunctionCall(FmgrInfo *flinfo, Datum val)
{
    bytea *result = NULL;
    bool pushed = false;

    pushed = SPI_push_conditional();

    result = DatumGetByteaP(FunctionCall1(flinfo, val));

    SPI_pop_conditional(pushed);

    return result;
}

/*
 * As above, for I/O functions identified by OID.  These are only to be used
 * in seldom-executed code paths.  They are not only slow but leak memory.
 */
Datum OidInputFunctionCall(Oid functionId, char *str, Oid typioparam, int32 typmod)
{
    FmgrInfo flinfo;

    fmgr_info(functionId, &flinfo);
    return InputFunctionCall(&flinfo, str, typioparam, typmod);
}

Datum OidInputFunctionCallForHive(Oid functionId, char *str, Oid typioparam, int32 typmod, bool *isNull)
{
    FmgrInfo flinfo;

    fmgr_info(functionId, &flinfo);
    return InputFunctionCallForHive(&flinfo, str, typioparam, typmod, isNull);
}

char *OidOutputFunctionCall(Oid functionId, Datum val)
{
    FmgrInfo flinfo;

    fmgr_info(functionId, &flinfo);
    return OutputFunctionCall(&flinfo, val);
}

Datum OidReceiveFunctionCall(Oid functionId, StringInfo buf, Oid typioparam, int32 typmod)
{
    FmgrInfo flinfo;

    fmgr_info(functionId, &flinfo);
    return ReceiveFunctionCall(&flinfo, buf, typioparam, typmod);
}

bytea *OidSendFunctionCall(Oid functionId, Datum val)
{
    FmgrInfo flinfo;

    fmgr_info(functionId, &flinfo);
    return SendFunctionCall(&flinfo, val);
}


/*
 * !!! OLD INTERFACE !!!
 *
 * fmgr() is the only remaining vestige of the old-style caller support
 * functions.  It's no longer used anywhere in the Postgres distribution,
 * but we should leave it around for a release or two to ease the transition
 * for user-supplied C functions.  OidFunctionCallN() replaces it for new
 * code.
 *
 * DEPRECATED, DO NOT USE IN NEW CODE
 */
char *fmgr(Oid procedureId, ...)
{
    FmgrInfo flinfo;
    FunctionCallInfoData fcinfo;
    int n_arguments;
    Datum result;

    fmgr_info(procedureId, &flinfo);

    InitFunctionCallInfoData(fcinfo, &flinfo, flinfo.fn_nargs, InvalidOid, NULL, NULL);
    n_arguments = fcinfo.nargs;

    if (n_arguments > 0) {
        va_list pvar;
        int i;

        if (n_arguments > FUNC_MAX_ARGS) {
            /* free args memory as soon as possible */
            FreeFunctionCallInfoData(fcinfo);
            ereport("GS_208140043", ERROR, (errcode(ERRCODE_TOO_MANY_ARGUMENTS), errmsg(
                "function %u has too many arguments (%d, maximum is %d)", flinfo.fn_oid, n_arguments, FUNC_MAX_ARGS)));
        }
        va_start(pvar, procedureId);

        for (i = 0; i < n_arguments; i++) {
            fcinfo.arg[i] = PointerGetDatum(va_arg(pvar, char *));
        }

        va_end(pvar);
    }

    result = FunctionCallInvoke(&fcinfo);

    /* free args memory as soon as possible */
    FreeFunctionCallInfoData(fcinfo);

    /* Check for null result, since caller is clearly not expecting one */
    if (fcinfo.isnull) {
        ereport("GS_208200056", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_UNEXPECTED_NULL_VALUE),
            errmsg("function %u returned NULL", flinfo.fn_oid)));
    }

    return DatumGetPointer(result);
}


/* -------------------------------------------------------------------------
 * Support routines for standard maybe-pass-by-reference datatypes
 *
 * int8, float4, and float8 can be passed by value if Datum is wide enough.
 * (For backwards-compatibility reasons, we allow pass-by-ref to be chosen
 * at compile time even if pass-by-val is possible.)  For the float types,
 * we need a support routine even if we are passing by value, because many
 * machines pass int and float function parameters/results differently;
 * so we need to play weird games with unions.
 *
 * Note: there is only one switch controlling the pass-by-value option for
 * both int8 and float8; this is to avoid making things unduly complicated
 * for the timestamp types, which might have either representation.
 * -------------------------------------------------------------------------
 */

#ifndef USE_FLOAT8_BYVAL
/* controls int8 too */

Datum Int64GetDatum(int64 X)
{
    int64 *retval = (int64 *)palloc(sizeof(int64));

    *retval = X;
    return PointerGetDatum(retval);
}
#endif
/* USE_FLOAT8_BYVAL */

Datum Float4GetDatum(float4 X)
{
#ifdef USE_FLOAT4_BYVAL
    union {
        float4 value;
        int32 retval;
    } myunion;

    myunion.value = X;
    return SET_4_BYTES(myunion.retval);
#else
    float4 *retval = (float4 *)palloc(sizeof(float4));

    *retval = X;
    return PointerGetDatum(retval);
#endif
}

#ifdef USE_FLOAT4_BYVAL

float4 DatumGetFloat4(Datum X)
{
    union {
        int32 value;
        float4 retval;
    } myunion;

    myunion.value = GET_4_BYTES(X);
    return myunion.retval;
}
#endif
/* USE_FLOAT4_BYVAL */

Datum Float8GetDatum(float8 X)
{
#ifdef USE_FLOAT8_BYVAL
    union {
        float8 value;
        int64 retval;
    } myunion;

    myunion.value = X;
    return SET_8_BYTES(myunion.retval);
#else
    float8 *retval = (float8 *)palloc(sizeof(float8));

    *retval = X;
    return PointerGetDatum(retval);
#endif
}

#ifdef USE_FLOAT8_BYVAL

float8 DatumGetFloat8(Datum X)
{
    union {
        int64 value;
        float8 retval;
    } myunion;

    myunion.value = GET_8_BYTES(X);
    return myunion.retval;
}
#endif
/* USE_FLOAT8_BYVAL */


/* -------------------------------------------------------------------------
 * Support routines for toastable datatypes
 * -------------------------------------------------------------------------
 */

struct varlena *pg_detoast_datum(struct varlena *datum)
{
    if (VARATT_IS_EXTENDED(datum)) {
        return heap_tuple_untoast_attr(datum);
    } else {
        return datum;
    }
}

struct varlena *pg_fast_detoast_datum(struct varlena *datum, Oid type)
{
    if (VARATT_IS_EXTENDED(datum)) {
        return heap_tuple_fast_untoast_attr(datum, type);
    } else {
        return datum;
    }
}

struct varlena *DetoastDatumBatch(struct varlena *datum, ScalarVector *arr)
{
    if (VARATT_IS_EXTENDED(datum)) {
        return HeapTupleUntoastAttrBatchMode(datum, arr);
    } else {
        return datum;
    }
}

struct varlena *pg_detoast_datum_copy(struct varlena *datum)
{
    if (VARATT_IS_EXTENDED(datum)) {
        return heap_tuple_untoast_attr(datum);
    } else {
        /* Make a modifiable copy of the varlena object */
        Size len = VARSIZE(datum);
        struct varlena *result = (struct varlena *)palloc(len);

        errno_t rc = memcpy_s(result, len, datum, len);
        securec_check(rc, "\0", "\0");

        return result;
    }
}

struct varlena *pg_detoast_datum_slice(struct varlena *datum, int32 first, int32 count)
{
    /* Only get the specified portion from the toast rel */
    return heap_tuple_untoast_attr_slice(datum, first, count);
}

struct varlena *pg_detoast_datum_packed(struct varlena *datum)
{
    if (VARATT_IS_COMPRESSED(datum) || VARATT_IS_EXTERNAL(datum)) {
        return heap_tuple_untoast_attr(datum);
    } else {
        return datum;
    }
}

/* -------------------------------------------------------------------------
 * Support routines for extracting info from fn_expr parse tree
 *
 * These are needed by polymorphic functions, which accept multiple possible
 * input types and need help from the parser to know what they've got.
 * Also, some functions might be interested in whether a parameter is constant.
 * -------------------------------------------------------------------------
 */

/*
 * Get the actual type OID of the function return type
 *
 * Returns InvalidOid if information is not available
 */
Oid get_fn_expr_rettype(FmgrInfo *flinfo)
{
    Node *expr = NULL;

    /*
     * can't return anything useful if we have no FmgrInfo or if its fn_expr
     * node has not been initialized
     */
    if (!flinfo || !flinfo->fn_expr) {
        return InvalidOid;
    }

    expr = flinfo->fn_expr;

    return exprType(expr);
}

/*
 * Get the actual type OID of a specific function argument (counting from 0)
 *
 * Returns InvalidOid if information is not available
 */
Oid get_fn_expr_argtype(FmgrInfo *flinfo, int argnum)
{
    /*
     * can't return anything useful if we have no FmgrInfo or if its fn_expr
     * node has not been initialized
     */
    if (!flinfo || !flinfo->fn_expr) {
        return InvalidOid;
    }

    return get_call_expr_argtype(flinfo->fn_expr, argnum);
}

Oid get_call_expr_argColid(Node *expr, int argnum)
{
    List *args = NIL;

    if (expr == NULL) {
        return InvalidOid;
    }

    if (IsA(expr, FuncExpr)) {
        args = ((FuncExpr *)expr)->args;
    } else if (IsA(expr, OpExpr)) {
        args = ((OpExpr *)expr)->args;
    } else if (IsA(expr, DistinctExpr)) {
        args = ((DistinctExpr *)expr)->args;
    } else if (IsA(expr, ScalarArrayOpExpr)) {
        args = ((ScalarArrayOpExpr *)expr)->args;
    } else if (IsA(expr, ArrayCoerceExpr)) {
        args = list_make1(((ArrayCoerceExpr *)expr)->arg);
    } else if (IsA(expr, NullIfExpr)) {
        args = ((NullIfExpr *)expr)->args;
    } else if (IsA(expr, WindowFunc)) {
        args = ((WindowFunc *)expr)->args;
    } else {
        return InvalidOid;
    }

    if (argnum < 0 || argnum >= list_length(args)) {
        return InvalidOid;
    }

    return exprCollation((Node *)list_nth(args, argnum));
}

Oid get_fn_expr_argColid(FmgrInfo *flinfo, int argnum)
{
    /*
     * can't return anything useful if we have no FmgrInfo or if its fn_expr
     * node has not been initialized
     */
    if (flinfo == NULL || flinfo->fn_expr == NULL) {
        return InvalidOid;
    }

    return get_call_expr_argColid(flinfo->fn_expr, argnum);
}

/*
 * Get the actual type OID of a specific function argument (counting from 0),
 * but working from the calling expression tree instead of FmgrInfo
 *
 * Returns InvalidOid if information is not available
 */
Oid get_call_expr_argtype(Node *expr, int argnum)
{
    List *args = NIL;
    Oid argtype;

    if (expr == NULL) {
        return InvalidOid;
    }

    if (IsA(expr, FuncExpr)) {
        args = ((FuncExpr *)expr)->args;
    } else if (IsA(expr, OpExpr)) {
        args = ((OpExpr *)expr)->args;
    } else if (IsA(expr, DistinctExpr)) {
        args = ((DistinctExpr *)expr)->args;
    } else if (IsA(expr, ScalarArrayOpExpr)) {
        args = ((ScalarArrayOpExpr *)expr)->args;
    } else if (IsA(expr, ArrayCoerceExpr)) {
        args = list_make1(((ArrayCoerceExpr *)expr)->arg);
    } else if (IsA(expr, NullIfExpr)) {
        args = ((NullIfExpr *)expr)->args;
    } else if (IsA(expr, WindowFunc)) {
        args = ((WindowFunc *)expr)->args;
    } else {
        return InvalidOid;
    }

    if (argnum < 0 || argnum >= list_length(args)) {
        return InvalidOid;
    }

    argtype = exprType((Node *)list_nth(args, argnum));

    /*
     * special hack for ScalarArrayOpExpr and ArrayCoerceExpr: what the
     * underlying function will actually get passed is the element type of the
     * array.
     */
    if (IsA(expr, ScalarArrayOpExpr) && argnum == 1) {
        argtype = get_base_element_type(argtype);
    } else if (IsA(expr, ArrayCoerceExpr) && argnum == 0) {
        argtype = get_base_element_type(argtype);
    }

    return argtype;
}

/*
 * Find out whether a specific function argument is constant for the
 * duration of a query
 *
 * Returns false if information is not available
 */
bool get_fn_expr_arg_stable(FmgrInfo *flinfo, int argnum)
{
    /*
     * can't return anything useful if we have no FmgrInfo or if its fn_expr
     * node has not been initialized
     */
    if (!flinfo || !flinfo->fn_expr) {
        return false;
    }

    return get_call_expr_arg_stable(flinfo->fn_expr, argnum);
}

/*
 * Find out whether a specific function argument is constant for the
 * duration of a query, but working from the calling expression tree
 *
 * Returns false if information is not available
 */
bool get_call_expr_arg_stable(Node *expr, int argnum)
{
    List *args = NIL;
    Node *arg = NULL;

    if (expr == NULL) {
        return false;
    }

    if (IsA(expr, FuncExpr)) {
        args = ((FuncExpr *)expr)->args;
    } else if (IsA(expr, OpExpr)) {
        args = ((OpExpr *)expr)->args;
    } else if (IsA(expr, DistinctExpr)) {
        args = ((DistinctExpr *)expr)->args;
    } else if (IsA(expr, ScalarArrayOpExpr)) {
        args = ((ScalarArrayOpExpr *)expr)->args;
    } else if (IsA(expr, ArrayCoerceExpr)) {
        args = list_make1(((ArrayCoerceExpr *)expr)->arg);
    } else if (IsA(expr, NullIfExpr)) {
        args = ((NullIfExpr *)expr)->args;
    } else if (IsA(expr, WindowFunc)) {
        args = ((WindowFunc *)expr)->args;
    } else {
        return false;
    }

    if (argnum < 0 || argnum >= list_length(args)) {
        return false;
    }

    arg = (Node *)list_nth(args, argnum);

    /*
     * Either a true Const or an external Param will have a value that doesn't
     * change during the execution of the query.  In future we might want to
     * consider other cases too, e.g. now().
     */
    if (IsA(arg, Const)) {
        return true;
    }

    if (IsA(arg, Param) && ((Param *)arg)->paramkind == PARAM_EXTERN) {
        return true;
    }

    return false;
}

/*
 * Get the VARIADIC flag from the function invocation
 *
 * Returns false (the default assumption) if information is not available
 *
 * Note this is generally only of interest to VARIADIC ANY functions
 */
bool get_fn_expr_variadic(FmgrInfo *flinfo)
{
    Node *expr = NULL;

    /*
     * can't return anything useful if we have no FmgrInfo or if its fn_expr
     * node has not been initialized
     */
    if (flinfo == NULL || flinfo->fn_expr == NULL) {
        return false;
    }

    expr = flinfo->fn_expr;

    if (IsA(expr, FuncExpr)) {
        return ((FuncExpr *)expr)->funcvariadic;
    } else {
        return false;
    }
}

/* -------------------------------------------------------------------------
 * Support routines for procedural language implementations
 * -------------------------------------------------------------------------
 */

/*
 * Verify that a validator is actually associated with the language of a
 * particular function and that the user has access to both the language and
 * the function.  All validators should call this before doing anything
 * substantial.  Doing so ensures a user cannot achieve anything with explicit
 * calls to validators that he could not achieve with CREATE FUNCTION or by
 * simply calling an existing function.
 *
 * When this function returns false, callers should skip all validation work
 * and call PG_RETURN_VOID().  This never happens at present; it is reserved
 * for future expansion.
 *
 * In particular, checking that the validator corresponds to the function's
 * language allows untrusted language validators to assume they process only
 * superuser-chosen source code.  (Untrusted language call handlers, by
 * definition, do assume that.)  A user lacking the USAGE language privilege
 * would be unable to reach the validator through CREATE FUNCTION, so we check
 * that to block explicit calls as well.  Checking the EXECUTE privilege on
 * the function is often superfluous, because most users can clone the
 * function to get an executable copy.  It is meaningful against users with no
 * database TEMP right and no permanent schema CREATE right, thereby unable to
 * create any function.  Also, if the function tracks persistent state by
 * function OID or name, validating the original function might permit more
 * mischief than creating and validating a clone thereof.
 */
bool CheckFunctionValidatorAccess(Oid validatorOid, Oid functionOid)
{
    HeapTuple procTup;
    HeapTuple langTup;
    Form_pg_proc procStruct;
    Form_pg_language langStruct;
    AclResult aclresult;

    /* Get the function's pg_proc entry */
    procTup = SearchSysCache1(PROCOID, ObjectIdGetDatum(functionOid));
    if (!HeapTupleIsValid(procTup)) {
        ereport("GS_208200057", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_CACHE_LOOKUP_FAILED),
            errmsg("cache lookup failed for function %u", functionOid)));
    }

    procStruct = (Form_pg_proc)GETSTRUCT(procTup);

    /*
    * Fetch pg_language entry to know if this is the correct validation
    * function for that pg_proc entry.
    */
    langTup = SearchSysCache1(LANGOID, ObjectIdGetDatum(procStruct->prolang));
    if (!HeapTupleIsValid(langTup)) {
        ereport("GS_208200098", ERROR, (errmodule(MOD_EXECUTOR), errcode(ERRCODE_CACHE_LOOKUP_FAILED),
            errmsg("cache lookup failed for language %u", procStruct->prolang)));
    }

    langStruct = (Form_pg_language)GETSTRUCT(langTup);

    if (langStruct->lanvalidator != validatorOid) {
        ereport("GS_208200058", ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
            errmsg("language validation function %u called for language %u instead of %u", validatorOid,
            procStruct->prolang, langStruct->lanvalidator)));
    }

    /* first validate that we have permissions to use the language */
    aclresult = pg_language_aclcheck(procStruct->prolang, GetUserId(), ACL_USAGE);
    if (aclresult != ACLCHECK_OK) {
        aclcheck_error(aclresult, ACL_KIND_LANGUAGE, NameStr(langStruct->lanname));
    }

    /*
    * Check whether we are allowed to execute the function itself. If we can
    * execute it, there should be no possible side-effect of
    * compiling/validation that execution can't have.
    */
    aclresult = pg_proc_aclcheck(functionOid, GetUserId(), ACL_EXECUTE);
    if (aclresult != ACLCHECK_OK) {
        AclcheckErrorDetail(aclresult, ACL_KIND_PROC,
            GetAclErrorInfo(convert_aclright_to_string(ACL_EXECUTE), GetUserId(),
            get_namespace_name(procStruct->pronamespace), NameStr(procStruct->proname)));
    }

    ReleaseSysCache(procTup);
    ReleaseSysCache(langTup);

    return true;
}

/*
 * Support routines for callers of fmgr-compatible functions
 *
 * These are for invocation of a specifically named function with a
 * directly-computed parameter list.  Note that neither arguments nor result
 * are allowed to be NULL.  Also, the function cannot be one that needs to
 * look at FmgrInfo, since there won't be any.
 */
Datum DirectCall0(bool *isRetNull, PGFunction func, Oid collation)
{
    FunctionCallInfoData fcinfo;
    Datum result = 0;

    if (*isRetNull) {
        PG_RETURN_VOID();
    }

    InitFunctionCallInfoData(fcinfo, NULL, 0, collation, NULL, NULL);

    result = (*func)(&fcinfo);

    if (fcinfo.isnull) {
        *isRetNull = true;
    } else {
        *isRetNull = false;
    }

    return result;
}

Datum DirectCall1(bool *isRetNull, PGFunction func, Oid collation, Datum arg1)
{
    FunctionCallInfoData fcinfo;
    Datum result = 0;

    if (*isRetNull) {
        PG_RETURN_VOID();
    }

    InitFunctionCallInfoData(fcinfo, NULL, 1, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.argnull[0] = false;

    result = (*func)(&fcinfo);

    if (fcinfo.isnull) {
        *isRetNull = true;
    } else {
        *isRetNull = false;
    }

    return result;
}

Datum DirectCall2(bool *isRetNull, PGFunction func, Oid collation, Datum arg1, Datum arg2)
{
    FunctionCallInfoData fcinfo;
    Datum result = 0;

    if (*isRetNull) {
        PG_RETURN_VOID();
    }

    InitFunctionCallInfoData(fcinfo, NULL, 2, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;

    result = (*func)(&fcinfo);

    if (fcinfo.isnull) {
        *isRetNull = true;
    } else {
        *isRetNull = false;
    }

    return result;
}

Datum DirectCall3(bool *isRetNull, PGFunction func, Oid collation, Datum arg1, Datum arg2, Datum arg3)
{
    FunctionCallInfoData fcinfo;
    Datum result = 0;

    if (*isRetNull) {
        PG_RETURN_VOID();
    }

    InitFunctionCallInfoData(fcinfo, NULL, 3, collation, NULL, NULL);

    fcinfo.arg[0] = arg1;
    fcinfo.arg[1] = arg2;
    fcinfo.arg[2] = arg3;
    fcinfo.argnull[0] = false;
    fcinfo.argnull[1] = false;
    fcinfo.argnull[2] = false;

    result = (*func)(&fcinfo);

    if (fcinfo.isnull) {
        *isRetNull = true;
    } else {
        *isRetNull = false;
    }

    return result;
}

void InitVecFunctionCallInfoData(FunctionCallInfoData *Fcinfo, FmgrInfo *Flinfo, int Nargs, Oid Collation,
    fmNodePtr Context, fmNodePtr Resultinfo)
{
    Fcinfo->flinfo = Flinfo;
    Fcinfo->context = Context;
    Fcinfo->resultinfo = Resultinfo;
    Fcinfo->fncollation = Collation;
    Fcinfo->isnull = false;
    Fcinfo->nargs = Nargs;
    Fcinfo->udfInfo.valid_UDFArgsHandlerPtr = false;
    Fcinfo->udfInfo.UDFResultHandlerPtr = NULL;
    Fcinfo->udfInfo.udfMsgBuf = makeStringInfo();
    if ((Nargs + EXTRA_NARGS) > FUNC_PREALLOCED_ARGS) {
        Fcinfo->arg = (Datum *)palloc0((Nargs + EXTRA_NARGS) * sizeof(Datum));
        Fcinfo->argnull = (bool *)palloc0((Nargs + EXTRA_NARGS) * sizeof(bool));
        Fcinfo->argTypes = (Oid *)palloc0((Nargs) * sizeof(Oid));
    } else {
        Fcinfo->arg = Fcinfo->prealloc_arg;
        Fcinfo->argnull = Fcinfo->prealloc_argnull;
        Fcinfo->argTypes = Fcinfo->prealloc_argTypes;
    }
    InitFuncCallUDFInfo(Fcinfo, Nargs, true);
    Fcinfo->refcursor_data.argCursor = NULL;
    Fcinfo->refcursor_data.returnCursor = NULL;
    Fcinfo->refcursor_data.return_number = 0;
}

void FreeFuncCallUDFInfo(FunctionCallInfoData *Fcinfo)
{
    if (Fcinfo->flinfo && Fcinfo->flinfo->fn_fenced) {
        for (int i = 0; i < BatchMaxSize; ++i) {
            pfree_ext(Fcinfo->udfInfo.UDFArgsHandlerPtr);
            Fcinfo->udfInfo.UDFArgsHandlerPtr = NULL;

            if (Fcinfo->udfInfo.udfMsgBuf->len > 0) {
                pfree_ext(Fcinfo->udfInfo.udfMsgBuf->data);
                resetStringInfo(Fcinfo->udfInfo.udfMsgBuf);
            }
            pfree_ext(Fcinfo->udfInfo.arg[i]);
            pfree_ext(Fcinfo->udfInfo.null[i]);
        }
        pfree_ext(Fcinfo->udfInfo.arg);
        pfree_ext(Fcinfo->udfInfo.null);
        pfree_ext(Fcinfo->udfInfo.result);
        pfree_ext(Fcinfo->udfInfo.resultIsNull);

        Fcinfo->udfInfo.arg = NULL;
        Fcinfo->udfInfo.null = NULL;
        Fcinfo->udfInfo.result = NULL;
        Fcinfo->udfInfo.resultIsNull = NULL;
        Fcinfo->udfInfo.valid_UDFArgsHandlerPtr = false;
        Fcinfo->flinfo->fn_fenced = false;
    }
}


/*
 * @Description: free refcursor_data when FreeFunctionCallInfoData
 * @in Fcinfo - function info data
 * @return -void
 */
void FreeFuncCallCursorInfo(FunctionCallInfoData *Fcinfo)
{
    if (Fcinfo != NULL) {
        pfree_ext(Fcinfo->refcursor_data.argCursor);
        pfree_ext(Fcinfo->refcursor_data.returnCursor);
        Fcinfo->refcursor_data.return_number = 0;
    }
}

/*
 * @Description: copy cursor data from Source_cursor to target_cursor
 * @in target_cursor - target cursor data
 * @in Source_cursor - source cursor data
 * @return -void
 */
void CopyCursorInfoData(Cursor_Data *target_cursor, Cursor_Data *Source_cursor)
{
    target_cursor->is_open = Source_cursor->is_open;
    target_cursor->found = Source_cursor->found;
    target_cursor->not_found = Source_cursor->not_found;
    target_cursor->row_count = Source_cursor->row_count;
    target_cursor->null_open = Source_cursor->null_open;
    target_cursor->null_fetch = Source_cursor->null_fetch;
    target_cursor->cur_dno = Source_cursor->cur_dno;
}

/*
 * @Description: judge whether the given function is a strict concat function in the compatible mode
 * @in funcId - the function's id
 * @return -bool
 */
bool IsStrictConcatFunc(const Oid funcId)
{
    /*
     * textcat() textanycat() and anytextcat() are regarded as strict function
     * when set behavior_compat_options to "strict_text_concat_td" in TD
     * when func in mysql
     */
    if (((TD_STRICT_TEXT_CONCAT && IS_TD_FORMAT) || IS_MYSQL_FORMAT) &&
        (funcId == TEXTCATFUNCOID || funcId == TEXTANYCATFUNCOID || funcId == ANYTEXTCATFUNCOID)) {
        return true;
    }

    /*
     * This function works on the compatible mode of concat functions.
     * The compatible mode of concat functions is set by a guc option called "behavior_compat_options".
     * Both textanycat and anytextcat are not aggregate function and do not return a set,
     * so there is no need to call this function in those cases.
     */
    if (STRICT_CONCAT_FUNCTIONS && (funcId == TEXTANYCATFUNCOID || funcId == ANYTEXTCATFUNCOID)) {
        return true;
    }

    return false;
}

/* If func is strict, must not call it for null args. */
bool NeedCallStrictFunc(FunctionCallInfo fcinfo)
{
    if (FUNCTION_IS_STRICT(fcinfo->flinfo)) {
        for (int i = 0; i < fcinfo->nargs; i++) {
            if (fcinfo->argnull[i]) {
                return false;
            }
        }
    }

    return true;
}
