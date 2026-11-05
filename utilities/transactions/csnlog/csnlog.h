
#pragma once

#include <string>
#include <mutex>

#include "rocksdb/types.h"
#include "rocksdb/env.h"
#include "options/db_options.h"
#include "utilities/transactions/csnlog/slru.h"

#define COMMITSEQNO_IS_INPROGRESS(csn)  (((csn) & MAX_COMMITSEQNO) == COMMITSEQNO_INPROGRESS || \
                                         (csn & COMMITSEQNO_XID_INPROGRESS) == COMMITSEQNO_XID_INPROGRESS)
#define COMMITSEQNO_IS_ABORTED(csn)     ((csn) == COMMITSEQNO_ABORTED)
#define COMMITSEQNO_IS_FROZEN(csn)      ((csn) == COMMITSEQNO_FROZEN)
#define COMMITSEQNO_IS_COMMITTED(csn)   (((csn) & MAX_COMMITSEQNO) >= COMMITSEQNO_FROZEN && \
                                         !COMMITSEQNO_IS_COMMITTING(csn) &&                 \
                                         !COMMITSEQNO_IS_XID_IN_PROGRESS(csn) &&            \
                                         !COMMITSEQNO_IS_SUBTRANS(csn))

#define COMMITSEQNO_IS_XID_IN_PROGRESS(csn) (((csn) & COMMITSEQNO_XID_INPROGRESS) == COMMITSEQNO_XID_INPROGRESS)

#define COMMITSEQNO_IS_SUBTRANS(csn)	(((csn) & COMMITSEQNO_SUBTRANS_BIT) == COMMITSEQNO_SUBTRANS_BIT)

#define COMMITSEQNO_IS_COMMITTING(csn)  (((csn) & COMMITSEQNO_COMMIT_INPROGRESS) == COMMITSEQNO_COMMIT_INPROGRESS)

#define GET_COMMITSEQNO(csn)            ((csn) & MAX_COMMITSEQNO)

/* CSN log partitions */
#define NUM_CSNLOG_PARTITIONS 256

/* We store the commit sequence number for each lsn */
#define CSNLOG_PER_PAGE (BLCKSZ / sizeof(CommitSequenceNumber))

#define CSNBufHashPartition(hashcode) \
	((hashcode) % NUM_CSNLOG_PARTITIONS)

namespace ROCKSDB_NAMESPACE {

constexpr const char* const CSN_LOG_DIR = "csnlog";

extern std::string CsnLogFileName(const std::string &dbname,
                                  const std::string &csn_seg_file_name);

class CSNLOGCtlData {
public:
    CSNLOGCtlData() {}

    ~CSNLOGCtlData();

    Status CSNLogSetCommitSeqNo(const uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn);
    Status CSNLogGetCommitSeqNo(uint64_t lsn, CommitSequenceNumber &csn);

    void Init(const char *dir, const DBOptions *db_options);
    void CSNLOGShmemInit(const char *dir);
    void BootStrapCSNLOG(void);
    /* Discard all cached slru pages so subsequent reads re-load from files.
     * Used on secondary DB after new csnlog files are downloaded */
    void ResetCSNLOG(void);
    void StartupCSNLOG(uint64_t lsn);
    void ShutdownCSNLOG(void);
    void CheckPointCSNLOG(void);
    void ExtendCSNLOG(uint64_t newestlsn);
    void TruncateCSNLOG(uint64_t oldestlsn);
    SequenceNumber GetTruncateLsn() const;
    Status RecoverMaxWrittenLsn(uint64_t &lsn);

    Status GetSortedCsnLogFiles(std::vector<std::string> &csnlogFiles) const;

    std::string ToString();

    // add for lsm backup
    void DisableCsnlogTruncate() {
        std::lock_guard<std::mutex> lock(truncate_mutex_);
        ++disable_csnlog_truncate_;
    }
    void EnableCsnlogTruncate(bool force) {
        std::lock_guard<std::mutex> lock(truncate_mutex_);
        // if force, we need to enable file deletions right away
        if (force) {
            // This operation is atomic and does not require CAS
            disable_csnlog_truncate_ = 0;
            return;
        }
        int expected = disable_csnlog_truncate_.load();
        while (expected > 0) {
            if (disable_csnlog_truncate_.compare_exchange_weak(
                    expected, expected - 1)) {
                break;
            }
        }
        // if (expected == 0) do nothing
    }

    // Separate from file-deletion pins: EnableFileDeletions(force=true) must
    // not revoke a live table-backup lease. Taking the mutex also drains any
    // truncate that had already passed its counter check.
    void PinForTableBackup() {
        std::lock_guard<std::mutex> lock(truncate_mutex_);
        ++table_backup_pins_;
    }
    void UnpinForTableBackup() {
        std::lock_guard<std::mutex> lock(truncate_mutex_);
        assert(table_backup_pins_ > 0);
        --table_backup_pins_;
    }

    void TEST_Crash();

private:
    std::mutex truncate_mutex_;
    size_t table_backup_pins_ = 0;
    std::atomic<SequenceNumber> truncateLsn{kMinUnCommittedSeq};
    /*
    * Link to shared-memory data structures for CLOG control
    */
    SlruCtlData ctls[NUM_CSNLOG_PARTITIONS];
    int64_t   lastExtendCSNLogpage; /* last extend csnlog page number */
    std::shared_ptr<Logger> log;
    char Dir[512];                  /* csnlog directory path */
    Env *env{nullptr};
    const DBOptions *db_options{nullptr};

    int ZeroCSNLOGPage(int64_t pageno);
    Status CSNLogSetPageStatus(const uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn, int64_t pageno);
    bool CSNLogSetCSN(SlruCtlData *ctl, uint64_t lsn, CommitSequenceNumber csn, int slotno);
    size_t CSNLOGShmemBuffers(void);

    // add for lsm backup
    std::atomic<int> disable_csnlog_truncate_ = 0;
};

} // namespace ROCKSDB_NAMESPACE
