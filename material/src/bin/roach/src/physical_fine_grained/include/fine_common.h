#ifndef FINE_COMMON_H
#define FINE_COMMON_H

#include <libgen.h>
#include <unordered_set>
#include "gauss_utils.h"
#include "roach_log.h"
#include "roach_common.h"
#include "roach_agent_common.h"
#include "mb/pg_wchar.h"

#define DEFAULT_TABLESPC_OID    1663
#define MAX_FG_NAME_LEN         64
#define MAX_FG_PATH_LEN         1024

#define MAX_OID_LEN             10
#define MAX_CNT_LEN             4
#define MAX_TYPE_LEN            4
#define EXTRA_SCHEMA_MAP_LEN   64
#define EXTRA_TABLE_MAP_LEN    64

#define JSON_DATABASE_CNT       2
#define JSON_SCHEMA_CNT         4
#define JSON_TABLE_CNT          6
#define JSON_RELATION_CNT       7

#define PG_XLOG_DIR     "pg_xlog"
#define PG_TBLSPC_DIR   "pg_tblspc"
#define PG_LOCATION_DIR "pg_location"
#define PG_REPLSLOT "pg_replslot"
#define PG_REWIND_BAK_DIR "pg_rewind_bak"
#define PG_CLOG_DIR "pg_clog"
#define PG_CSNLOG_DIR "pg_csnlog"
#define PG_MULTIXACT "pg_multixact"
#define PG_TWOPHASE  "pg_twophase"
#define DISK_CACHE_DIR "disk_cache"
#define DUMMY_CACHE_DIR "dummy_cache"
#define KV_STORE "kvstore"

#define DIR_ROW  "row"
#define DIR_COL  "col"
#define DIR_BASE "base"
#define NEW_LINE "\n"

#define FAILED_INFO "failed_info"
#define COPY_FAILED_LIST "copy_failed_table.list"

/* Zero-copy backup related constants */
#define ROCKSDB_META_DIR "rocksdbMeta"
#define ROCKSDB_META_TAR "rocksdb.metadata.tar.gz"
#define CVW_BACKUP_DIR "cvwbackup"
#define CVW_RESTORE_DIR "cvwrestore"
#define TABLE_SST_BACKUP_DIR "table_backup"
#define TABLE_SST_RESTORE_DIR "table_sst"
#define TABLE_SST_META_DIR "tableBackupMeta"
#define TABLE_SST_META_TAR "table.sst.tar.gz"

#define IS_PARTITION_TYPE(type) \
        (type == REL_ROW_PART || type == REL_COL_PART)
#define IS_CUBASE_TYPE(type) \
        (type == REL_COL_TABLE || type == REL_COL_PART || \
         type == REL_COL_HSTORE_UPDATE_DELTA || type == REL_COL_PART_HSTORE_UPDATE_DELTA)

#define IS_INCRE_FINERESTORE()  (clioptions.bIncremental && clioptions.isPhyFineGrained)
#define IS_FINERESTORE_LASTKEY() (!clioptions.restoreFileOnly && clioptions.isPhyFineGrained)

struct SchemasObj {
    string schemaName;
    uint32_t tableCnt {0};
    vector<string> tables;
};

struct DbObj {
    uint32_t dbOid {0};
    string dbName;
    int encoding;
    uint32_t schemaCnt {0};
    vector<SchemasObj> schemas;
    unordered_set<string> excludeTables;
};

typedef struct tagDataBaseEntry {
    uint32_t oid;
    char *dbName;
    uint32_t schemaCnt;
    int encoding;
    parray *schemaList;
    vector<SchemasObj> *schemaObjVec;
    unordered_set<string> *excludeTables;
} DataBaseEntry;

typedef enum FineBackupLevel {
    FINE_BACKUP_FULL = 0,
    FINE_BACKUP_DATABASE,
    FINE_BACKUP_SCHEMA,
    FINE_BACKUP_TABLE
} FineBackupLevel;

typedef struct FineRestoreBaseMeta {
    ROACH_MEDIA_TYPE mediaType;
    BACKUP_MODE_TYPE bkpMode;
    char *bkpKey;
    char *dbName;
    bool  cleanTable;
} FineRestoreBaseMeta;

typedef struct RestoreListEntry {
    char *schemaName;
    uint32_t tblCnt;
    parray *tables;
} RestoreListEntry;

typedef struct RestoreListCell {
    char *schemaName;
    char *tableName;
    char *targetSchema;
    char *targetTable;
    uint32_t tableType;
} RestoreListCell;

typedef struct FilterRelation {
    char *dbName;
    char *instName;
    parray *filterList;
} FilterRelation;

typedef struct RestoreInstInfo {
    char *instName;
    char *instPath;
    uint32_t dbOid;
    uint32_t port;
    uint32_t oldDbOid;
    uint32_t tableSpaceOid;
    GSCONN *conn;
    uint32_t nodeTotalCount;
    uint32_t nodeBucketMapFirstVal;
    char *targetInstName;
} RestoreInstInfo;

typedef struct NewTableJsonMap {
    char     *mapJsonBuf;
    uint32_t mapBufSize;
} NewTableJsonMap;

typedef enum FineThreadState {
    FINE_NONE = 0,
    FINE_INIT,
    FINE_STARTED,
    FINE_IN_PROGRESS,
    FINE_COMPLETED,
    FINE_EXIT_ERROR
} FineWorkerState;

bool IsFineBackupType(const BACKUP_MODE_TYPE &eBackupType);
ERROR_CODE CheckTargetTableExist(RestoreListCell *cell, GSCONN *conn, bool *exist);
ERROR_CODE GsCleanBeforeRestoreNewTables(int cnPort);
ERROR_CODE GsCleanBeforeRestoreReachConsisitency(uint32_t coordinatorPort, char *hostname);
std::string ConvertToUtf8(const int encoding, const std::string& inStr);
void SetClientEncodingToUtf8(GSCONN *conn, const char* dbName);

inline bool IsRestoreListCellValid(RestoreListCell *cell)
{
    return cell == NULL || cell->schemaName == NULL || cell->tableName == NULL ||
        cell->targetSchema == NULL || cell->targetTable == NULL;
}

namespace fineGrained {
    FineBackupLevel GetFineBackupLevel();
    void GetIncrementalCBMQuery(string &query, uint32_t dbOid, const string &schemaList);
    ERROR_CODE WriteTableNameToFile(const char *dbName, const char *schemaName, const char *tableName);
}
#endif

