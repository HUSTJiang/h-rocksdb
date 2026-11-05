#ifndef FINE_META_REVERT_H
#define FINE_META_REVERT_H

#include <string>
#include "error_codes.h"
#include "c.h"

namespace fineGrained {
    /*
     * MetaRevertInfo - Snapshot info entry from pgxc_group_subscription.
     * Only one record expected (global barrier CSN for zero-copy backup).
     */
    struct MetaRevertInfo {
        uint32_t vwOid;             /* source_oid from pgxc_group_subscription */
        CommitSeqNo barrierCsn;      /* barrierCsn at barrier point */
        std::string lastQueryTime; /* last_query_time as text (queried via ::text cast) */
        TransactionId oldestXmin;  /* oldest_xmin at barrier point */
    };

    struct RenameMapEntry {
        std::string bucket;
        std::string prefix;
        std::string oldRelfilenode;
        std::string newRelfilenode;
    };

    /*
     * MetaSnapshot - Holds snapshot info queried from pgxc_group_subscription
     * for zero-copy backup. Only one global barrier CSN is needed.
     */
    class MetaSnapshot {
    public:
        MetaSnapshot() : m_metaRevertInfo() {}
        ~MetaSnapshot() {}

        /* Query pgxc_group_subscription for the backup_delay subscription record.
         * Condition: type='backup_delay_read'. Only one record expected.
         * Populates m_metaRevertInfo. Fail-fast if no record exists. */
        ERROR_CODE QueryFromSubscription();

        /* Save snapshot info to ${metaDir}/snapshot.info as JSON format.
         * Fail-fast if write fails. */
        ERROR_CODE SaveSnapshotInfo(const char *metaDir);

        static ERROR_CODE GetBarrierCsnFromSnapshotInfo(const char *metaDir, CommitSeqNo &barrierCsn);

        /* Read both fields from the same snapshot.info for SST export. */
        static ERROR_CODE GetBackupViewFromSnapshotInfo(const char *metaDir,
            CommitSeqNo &barrierCsn, TransactionId &oldestXmin);

    private:
        ERROR_CODE BuildSnapshotJson(char **jsonStr, uint32_t *jsonStrLen);

        MetaRevertInfo m_metaRevertInfo{};
    };
}

#endif /* FINE_META_REVERT_H */
