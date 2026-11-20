/* -------------------------------------------------------------------------
 *
 * csnlog.c
 * Tracking Commit-Sequence-Number and in-progress lsn.
 *
 * -------------------------------------------------------------------------
 */
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <thread>
#include <vector>
#include "env/io_posix.h"
#include "rocksdb/io_status.h"
#include "rocksdb/status.h"
#include "logging/logging.h"

#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"


#define LSNToCSNPage(lsn) ((lsn) / (uint64_t)CSNLOG_PER_PAGE)
#define LSNToCSNPgIndex(lsn) ((lsn) % (uint64_t)CSNLOG_PER_PAGE)

#define MAX_CSNLOG_PAGE_NUMBER (LSNToCSNPage(((uint64_t)0xFFFFFFFFFFFFFFF)))

/* We allocate new log pages in batches, must be power of 2 */
#define BATCH_SIZE 32

#define MAXPGPATH 1024

namespace ROCKSDB_NAMESPACE {

std::string CsnLogFileName(const std::string &dbname,
                           const std::string &csn_seg_file_name) {
    return dbname + "/" + CSN_LOG_DIR + "/" + csn_seg_file_name;
}

#define CsnlogCtl(n) (&ctls[CSNBufHashPartition(n)])

#define CSN_RWLOCK_READLOCK_ACQUIRE(pageno) (CsnlogCtl(pageno)->shared->controlLock.ReadLock())
#define CSN_RWLOCK_WRITELOCK_ACQUIRE(pageno) (CsnlogCtl(pageno)->shared->controlLock.WriteLock())
#define CSN_RWLOCK_RELEASE(pageno) (CsnlogCtl(pageno)->shared->controlLock.UnLock())

/*
 * CSNLogSetCommitSeqNo
 *
 * lsnarray is array of lsn which need to set CSN status, arraylen is length of lsnarray.
 * lsnarray must be sorted in lsn ascending order
 *
 * csn is the commit sequence number of current transaction. It should be
 * COMMITSEQNO_ABORTED for abort cases.
 *
 * Return Status::OK() if there's no ERROR in page read, else return error status.
 */
Status CSNLOGCtlData::CSNLogSetCommitSeqNo(const uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn)
{
    size_t i = 0;
    size_t offset = 0;

    for (;;) {
        int num_on_page = 1;
        int64_t pageno = LSNToCSNPage(lsnarray[offset]);

        while (++i < arraylen && (int64_t)LSNToCSNPage(lsnarray[i]) == pageno) {
            num_on_page++;
        }

        Status status = CSNLogSetPageStatus(lsnarray + offset, num_on_page, csn, pageno);
        if (!status.ok()) {
            return status;
        }

        if (i >= arraylen) {
            break;
        }

        offset = i;
    }

    return Status::OK();
}

Status CSNLOGCtlData::CSNLogSetCommitSeqNoRange(
    uint64_t start, size_t count, CommitSequenceNumber csn)
{
    if (count == 0) {
        return Status::OK();
    }
    if (count - 1 > std::numeric_limits<uint64_t>::max() - start) {
        return Status::InvalidArgument("CSNLOG sequence range overflows");
    }

    for (;;) {
        const int64_t pageno = LSNToCSNPage(start);
        const size_t on_page = std::min<size_t>(
            count, CSNLOG_PER_PAGE - LSNToCSNPgIndex(start));
        Status status = CSNLogSetPageStatusImpl(
            on_page, [start](size_t i) { return start + i; }, csn, pageno);
        if (!status.ok()) {
            return status;
        }
        count -= on_page;
        if (count == 0) {
            return Status::OK();
        }
        start += on_page;
    }
}

/**
 * @in lsnarray - array of lsn which need to set CSN status
 * @in arraylen -  length of lsnarray
 * @in csn - the csn to be set
 * @in pageno - the page number
 *
 * @return - Status::OK() if there's no ERROR in page read, else return error status.
 */
Status CSNLOGCtlData::CSNLogSetPageStatus(const uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn, int64_t pageno)
{
    return CSNLogSetPageStatusImpl(
        arraylen, [lsnarray](size_t i) { return lsnarray[i]; }, csn, pageno);
}

template <typename SequenceAt>
Status CSNLOGCtlData::CSNLogSetPageStatusImpl(
    size_t count, SequenceAt sequence_at, CommitSequenceNumber csn,
    int64_t pageno)
{
    int slot;
    bool modified = false;

    /* lock is acquired by SimpleLruReadPage_ReadOnly */
    Status status = CsnlogCtl(pageno)->SimpleLruReadPage_ReadOnly(pageno, sequence_at(0), slot);
    if (!status.ok()) {
        return status;
    }

    for (size_t i = 0; i < count; i++) {
        const uint64_t lsn = sequence_at(i);
        assert(CsnlogCtl(pageno)->shared->page_number[slot] == (int64_t)LSNToCSNPage(lsn));

        if (CSNLogSetCSN(CsnlogCtl(pageno), lsn, csn, slot)) {
            modified = true;
        }
    }

    if (modified) {
        CsnlogCtl(pageno)->shared->page_dirty[slot] = true;
    }

    CSN_RWLOCK_RELEASE(pageno);
    return Status::OK();
}

/**
 * @Description: Sets the commit status of a single transaction.
 * Return true is page is modified.
 *
 * Must be called with CSNLogControlLock held
 * @in ctl -  the slru log control data
 * @in lsn -  the transaction id
 * @in csn - the csn to be set
 * @in slotno - the slot id to set csn
 * @return -  return true if the csn is not aborted, else return false
 */
bool CSNLOGCtlData::CSNLogSetCSN(SlruCtlData *ctl, uint64_t lsn, CommitSequenceNumber csn, int slotno)
{
    int entryno = LSNToCSNPgIndex(lsn);
    CommitSequenceNumber *ptr = NULL, value;

    ptr = (CommitSequenceNumber *)(ctl->shared->page_buffer[slotno] + entryno * sizeof(CommitSequenceNumber));
    value = *ptr;

    /*
     * Two state changes don't allowed:
     * 1, commit to commit with different csn
     * 2, commit to abort
     * abort to commit is allowed, print a warning.
     * (Allow setting again to same value.)
     */

    if (COMMITSEQNO_IS_COMMITTED(value) && COMMITSEQNO_IS_ABORTED(csn)) {
        ROCKS_LOG_FATAL(log, "csn log state change from %lu to %lu is not allowed!", value, csn);
        LogFlush(log);
        abort();
    }

    if (csn > COMMITSEQNO_FIRST_NORMAL && COMMITSEQNO_IS_ABORTED(value) && COMMITSEQNO_IS_COMMITTED(csn)) {
        ROCKS_LOG_WARN(log, "csn log state change from %lu to %lu is dangerous!", value, csn);
    }

    ROCKS_LOG_DEBUG(log, "CSNLogSetCSN lsn %lu csn %lu", lsn, csn);
    if (!COMMITSEQNO_IS_ABORTED(*ptr)) {
        if (csn > COMMITSEQNO_FIRST_NORMAL && value != csn && COMMITSEQNO_IS_COMMITTED(value) && COMMITSEQNO_IS_COMMITTED(csn)) {
            ROCKS_LOG_FATAL(log, "csn log state change from %lu to %lu is not allowed!", value, csn);
            LogFlush(log);
            abort();
        }
        *ptr = csn;
        return true;
    } else {
        return false;
    }
}

/**
 * @Description: Interrogate the CSN of a transaction in the CSN log.
 * @in lsn -  the transaction id
 * @out csn - the csn of the input lsn
 * @return -  return Status::OK() if there's no ERROR in page read, else return error status.
 */
Status CSNLOGCtlData::CSNLogGetCommitSeqNo(uint64_t lsn, CommitSequenceNumber &csn)
{
    int slot;
    int64_t pageno = LSNToCSNPage(lsn);
    int entryno = LSNToCSNPgIndex(lsn);

    Status status = CsnlogCtl(pageno)->SimpleLruReadPage_ReadOnly(pageno, lsn, slot);
    if (status.ok()) {
        csn = *(CommitSequenceNumber *)(CsnlogCtl(pageno)->shared->page_buffer[slot] + entryno * sizeof(CommitSequenceNumber));
    }

    CSN_RWLOCK_RELEASE(pageno);
    if (log != nullptr && log->GetInfoLogLevel() <= InfoLogLevel::DEBUG_LEVEL) {
        ROCKS_LOG_DEBUG(log, "CSNLogGetCommitSeqNo lsn %lu csn %lu", lsn, csn);
    }
    return status;
}

/**
 * @Description: Number of shared CSNLOG buffers.
 * @return -  return the number of shared CSNLOG buffers.
 */
size_t CSNLOGCtlData::CSNLOGShmemBuffers(void)
{
    return 64;
}

void CSNLOGCtlData::Init(const char *dir, const DBOptions *dbOptions)
{
    log = dbOptions->info_log;
    this->env = dbOptions->env;
    this->db_options = dbOptions;
    return CSNLOGShmemInit(dir);
}

std::string CSNLOGCtlData::ToString()
{
    return "";
}

/**
 * @Description: Initialize the csnlog lru buffer
 * @return -  no return
 */
void CSNLOGCtlData::CSNLOGShmemInit(const char *dir)
{
    int nslots = CSNLOGShmemBuffers();

    strncpy(this->Dir, dir, sizeof(this->Dir) - 1);
    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        SlruSharedData *share = (SlruSharedData *)malloc(SlruCtlData::SimpleLruShmemSize(nslots));

        this->ctls[i].shared = share;
        this->ctls[i].SimpleLruInit(nslots, this->Dir, log, env);
    }
}

CSNLOGCtlData::~CSNLOGCtlData()
{
    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        if (!this->ctls[i].shared) {
            continue;
        }

        this->ctls[i].shared->~SlruSharedData();
        free(this->ctls[i].shared);
        this->ctls[i].shared = nullptr;
    }
    env = nullptr;
}

/**
 * @Description: This func must be called ONCE on system install.  It creates
 * the initial CSNLOG segment.  (The pg_csnlog directory is assumed to
 * have been created by initdb, and CSNLOGShmemInit must have been
 * called already.)
 * @return -  no return
 */
void CSNLOGCtlData::BootStrapCSNLOG(void)
{
    int slotno;

    /* Create and zero the first BATCH_SIZE page of the commit log */
    for (int64_t pageno = 0; pageno < BATCH_SIZE; pageno++) {
        CSN_RWLOCK_WRITELOCK_ACQUIRE(pageno);
        slotno = ZeroCSNLOGPage(pageno);

        /* Make sure it's written out */
        CsnlogCtl(pageno)->SimpleLruWritePage(slotno);
        if (CsnlogCtl(pageno)->shared->page_dirty[slotno]) {
            ROCKS_LOG_FATAL(log, "Initialize the csn log failed.");
            LogFlush(log);
            abort();
        }
        CSN_RWLOCK_RELEASE(pageno);
    }

    this->lastExtendCSNLogpage = BATCH_SIZE - 1;
}

/**
 * @Description: This func must be called ONCE on system install after Init()
 * Recover max written lsn by scanning log dir  
 * @out csn - the csn of the input lsn
 * @return -  return Status::OK() if there's no ERROR in recover, else return error status.
 */
Status CSNLOGCtlData::RecoverMaxWrittenLsn(uint64_t &lsn)
{
    std::vector<std::string> csn_seg_filenames;
    Status s = GetSortedCsnLogFiles(csn_seg_filenames);
    if (!s.ok()) {
        return s;
    }

    if (csn_seg_filenames.empty()) {
        lsn = 0;
        return Status::OK();
    }

    // Recover truncateLsn from the oldest remaining segment file.
    // TruncateCSNLOG deletes old segment files, so the oldest remaining
    // segment's starting LSN is a safe lower bound for truncateLsn:
    // any seq below it has been truncated from csnlog, meaning the
    // transaction was definitely committed.
    //
    // This benefits both secondary and primary DB:
    // - Secondary: never runs checkpoint, so truncateLsn would stay at 1
    //   without this recovery. The fast path (seq < truncateLsn) would be
    //   permanently disabled, forcing every visibility check to query csnlog.
    // - Primary: at startup before the first checkpoint, truncateLsn is 1.
    //   This recovery enables the fast path during that window. After the
    //   first checkpoint, TruncateCSNLOG updates truncateLsn to the precise
    //   value (oldestXmin), making this recovery irrelevant.
    //
    // The recovered value is conservative (lower by ~1 segment due to
    // TruncateCSNLOG's cutoffPage reservation), so it cannot cause incorrect
    // visibility decisions. The guard condition (truncateLsn < oldest_seg_lsn)
    // ensures we never lower an already-set value.
    uint64_t oldest_segno = strtoull(csn_seg_filenames.front().c_str(), NULL, 16);
    SequenceNumber oldest_seg_lsn = oldest_segno * SLRU_PAGES_PER_SEGMENT * CSNLOG_PER_PAGE;
    if (oldest_seg_lsn > kMinUnCommittedSeq && truncateLsn < oldest_seg_lsn) {
        truncateLsn.store(oldest_seg_lsn);
        ROCKS_LOG_INFO(log, "recover truncateLsn to %lu from oldest csnlog segment %lu",
                       oldest_seg_lsn, oldest_segno);
    }

    std::string max_seg_filename = csn_seg_filenames.back();
    uint64_t max_segno = strtoull(max_seg_filename.c_str(), NULL, 16);

    std::string max_seg_filepath = std::string(this->Dir) + "/" + max_seg_filename;
    
    uint64_t max_segno_file_size = 0;
    IOOptions io_opts;
    IOStatus io_s = env->GetFileSystem()->GetFileSize(max_seg_filepath, io_opts, &max_segno_file_size, nullptr);

    if (!io_s.ok()) {
        return io_s;
    }

    lsn = max_segno * SLRU_PAGES_PER_SEGMENT * CSNLOG_PER_PAGE +
          max_segno_file_size / sizeof(CommitSequenceNumber) - 1;

    return Status::OK();
}

/**
 * @Description: Get all csnlog files
 * @out csn - the csnlog files sorted by segment number
 * @return -  return Status::OK() if there's no ERROR, else return error status.
 */
Status CSNLOGCtlData::GetSortedCsnLogFiles(std::vector<std::string> &csnlogFiles) const
{
    csnlogFiles.clear();

    const std::shared_ptr<FileSystem> &fs = env->GetFileSystem();

    IOOptions io_opts;
    std::vector<std::string> filesInCsnlogDir;
    IOStatus io_s = fs->GetChildren(this->Dir, io_opts, &filesInCsnlogDir, nullptr);
    if (!io_s.ok())  {
        return io_s;
    }

    if (filesInCsnlogDir.empty()) {
        return Status::OK();
    }

    for (const auto &csnLogFile : filesInCsnlogDir) {
        if (SlruCtlData::SlruFileIsValid(csnLogFile.c_str())) {
            csnlogFiles.push_back(csnLogFile);
        }
    }

    // sort by filename to get max_segno
    std::sort(csnlogFiles.begin(), csnlogFiles.end());

    return Status::OK();
}

/**
 * @Description: Initialize (or reinitialize) a page of CLOG to zeroes.
 * If writeXlog is TRUE, also emit an XLOG record saying we did this.
 *
 * The page is not actually written, just set up in shared memory.
 * The slot number of the new page is returned.
 *
 * Control lock must be held at entry, and will be held at exit.
 * @in pageno -  the page of csn log to be zeroed
 * @return -  return the buffer slot for the page
 */
int CSNLOGCtlData::ZeroCSNLOGPage(int64_t pageno)
{
    return CsnlogCtl(pageno)->SimpleLruZeroPage(pageno);
}

/**
 * @Description: This must be called ONCE during postmaster or standalone-backend startup,
 * after StartupXLOG has initialized ShmemVariableCache->nextXid.
 *
 * oldestActiveXID is the oldest XID of any prepared transaction, or nextXid
 * if there are none.
 * @in oldestActiveXID -  the oldest active transaction id
 * @return -  no return
 */
void CSNLOGCtlData::StartupCSNLOG(uint64_t lsn)
{
    this->lastExtendCSNLogpage = LSNToCSNPage(lsn);
    ROCKS_LOG_INFO(log, "startup csnlog without extend at lsn:%ld, pageno:%ld", lsn, this->lastExtendCSNLogpage);
}

/**
 * @Description: This must be called ONCE during postmaster or standalone-backend shutdown
 * @return -  no return
 */
void CSNLOGCtlData::ShutdownCSNLOG(void)
{
    /*
     * Flush dirty CSNLOG pages to disk
     *
     * This is not actually necessary from a correctness point of view. We do
     * it merely as a debugging aid.
     */
    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        CsnlogCtl(i)->SimpleLruFlush(false);
    }
}

void CSNLOGCtlData::ResetCSNLOG(void)
{
    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        SlruSharedData *shared = CsnlogCtl(i)->shared;
        if (shared == nullptr) {
            continue;
        }
        shared->controlLock.WriteLock();
        for (int slotno = 0; slotno < shared->num_slots; slotno++) {
            if (shared->page_status[slotno] == SLRU_PAGE_VALID) {
                shared->page_status[slotno] = SLRU_PAGE_EMPTY;
                shared->page_dirty[slotno] = false;
            }
        }
        shared->controlLock.UnLock();
    }
}

/**
 * @Description: Perform a checkpoint --- either during shutdown, or on-the-fly
 * @return -  no return
 */
void CSNLOGCtlData::CheckPointCSNLOG(void)
{
    // A checkpoint normally has only a handful of dirty pages in each
    // partition. Flushing the 256 partitions one after another serializes
    // hundreds of small pwrite + fsync pairs behind one another, so the
    // checkpoint cost is dominated by fsync latency rather than by the tiny
    // amount of data written. Partitions share no state besides the read-only
    // logger/environment, and writers only hold one partition's control lock,
    // so flushing them concurrently is safe.
    //
    // All partitions also share segment files: page numbers come from the same
    // LSN space, so a typical checkpoint writes just one or two files. The
    // workers therefore only write pages and close their descriptors; after
    // every page is on disk, each distinct segment is fsynced once instead of
    // once per partition.
    static constexpr unsigned kMaxFlushThreads = 32;
    const unsigned hw = std::max(1u, std::thread::hardware_concurrency());
    const int workers = static_cast<int>(
        std::min<unsigned>(NUM_CSNLOG_PARTITIONS,
                           std::min(hw, kMaxFlushThreads)));

    std::mutex segments_mutex;
    std::vector<int64_t> segments;
    std::atomic<int> next{0};
    const auto flush_partitions = [this, &next, &segments,
                                   &segments_mutex]() {
        std::vector<int64_t> local;
        for (;;) {
            const int i = next.fetch_add(1, std::memory_order_relaxed);
            if (i >= NUM_CSNLOG_PARTITIONS) {
                break;
            }
            CsnlogCtl(i)->SimpleLruFlush(true, false /*sync_files*/, &local);
        }
        if (!local.empty()) {
            std::lock_guard<std::mutex> lock(segments_mutex);
            segments.insert(segments.end(), local.begin(), local.end());
        }
    };
    auto sync_written_segments = [this, &segments]() {
        if (segments.empty()) return;
        std::sort(segments.begin(), segments.end());
        segments.erase(std::unique(segments.begin(), segments.end()),
                       segments.end());
        (void)CsnlogCtl(0)->SyncWrittenSegments(segments);
    };

    if (workers <= 1) {
        for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
            CsnlogCtl(i)->SimpleLruFlush(true, false /*sync_files*/, &segments);
        }
        sync_written_segments();
        return;
    }

    std::vector<std::thread> helpers;
    helpers.reserve(workers - 1);
    for (int i = 1; i < workers; i++) {
        helpers.emplace_back(flush_partitions);
    }
    flush_partitions();
    for (auto& helper : helpers) {
        helper.join();
    }
    sync_written_segments();
}

/**
 * @Description: Make sure that CSNLOG has room for a newly-allocated XID.
 *
 * NB: this is called while holding XidGenLock.  We want it to be very fast
 * most of the time; even when it's not so fast, no actual I/O need happen
 * unless we're forced to write out a dirty clog or xlog page to make room
 * in shared memory.
 * @in newestLsn -  the transaction id to be extend on csn log
 * @return -  no return
 */
void CSNLOGCtlData::ExtendCSNLOG(uint64_t newestLsn)
{
    int64_t pageno;

    int64_t lastExtendPage, newExtendPage;
    uint64_t lastExtendLSN;

    if (newestLsn == 0) {
        return;
    }

    /*
     * In PGXC, it may be that a node is not involved in a transaction,
     * and therefore will be skipped, so we need to detect this by using
     * the latest_page_number instead of the pg index.
     *
     * Also, there is a special case of when transactions wrap-around that
     * we need to detect.
     */
    pageno = LSNToCSNPage(newestLsn);

    lastExtendPage = this->lastExtendCSNLogpage;
    lastExtendLSN = (lastExtendPage + 1) * CSNLOG_PER_PAGE - 1;
    if (lastExtendLSN < newestLsn) {
        /* The next BATCH_SIZE is the end page */
        newExtendPage = ((uint64_t)pageno + BATCH_SIZE) & (~(BATCH_SIZE - 1));
        assert(newExtendPage <= (int64_t)MAX_CSNLOG_PAGE_NUMBER);

        while (++lastExtendPage != newExtendPage) {
            CSN_RWLOCK_WRITELOCK_ACQUIRE(lastExtendPage);
            ZeroCSNLOGPage(lastExtendPage);
            CSN_RWLOCK_RELEASE(lastExtendPage);
        }

        this->lastExtendCSNLogpage = newExtendPage - 1;
        ROCKS_LOG_DEBUG(log, "extend csnlog to lsn:%ld, pageno:%ld", newestLsn, this->lastExtendCSNLogpage);
    }
}

/**
 * @Description: Get the last truncate lsn used by TruncateCSNLOG
 * @return -  return the last truncate lsn
 */
SequenceNumber CSNLOGCtlData::GetTruncateLsn() const
{
    return truncateLsn;
}

/**
 * @Description: Remove all CSNLOG segments before the one holding the passed transaction ID
 *
 * This is normally called during checkpoint, with oldestlsn being the
 * oldest TransactionXmin of any running transaction.
 * @in oldestlsn -  the oldest xmin
 * @return -  no return
 */
void CSNLOGCtlData::TruncateCSNLOG(uint64_t oldestlsn)
{
    // add for stop truncate csnlog when lsm backup
    if (disable_csnlog_truncate_ > 0) {
        return;
    }

    if (truncateLsn < oldestlsn) {
        truncateLsn.store(oldestlsn);
    } else {
        return;
    }

    /*
     * The cutoff point is the start of the segment containing oldestlsn. We
     * pass the *page* containing oldestlsn to SimpleLruTruncate.
     */
    int64_t cutoffPage = LSNToCSNPage(oldestlsn);

    /*
     * The cutoff point is the start of the segment containing cutoffPage.
     */
    cutoffPage -= cutoffPage % SLRU_PAGES_PER_SEGMENT;

    /*
     * As vacuum(analyze) don't acquire handle on GTM, the calculated OldestXmin may be too large.
     * So need to reserve one csnlog here to avoid csnlog not found exception.
     */
    if (cutoffPage <= SLRU_PAGES_PER_SEGMENT) {
        return;
    }

    cutoffPage -= SLRU_PAGES_PER_SEGMENT;

    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        SlruCtlData *ctl = CsnlogCtl(i);
        SlruShared shared = ctl->shared;

        /*
         * Scan shared memory and remove any pages preceding the cutoff page, to
         * ensure we won't rewrite them later.  (Since this is normally called in
         * or just after a checkpoint, any dirty pages should have been flushed
         * already ... we're just being extra careful here.)
         */
        shared->controlLock.WriteLock();

    restart:

        for (int slotno = 0; slotno < shared->num_slots; slotno++) {
            if (shared->page_status[slotno] == SLRU_PAGE_EMPTY)
                continue;
            if (shared->page_number[slotno] >= cutoffPage)
                continue;

            /*
             * If page is clean, just change state to EMPTY (expected case).
             */
            if (shared->page_status[slotno] == SLRU_PAGE_VALID && !shared->page_dirty[slotno]) {
                shared->page_status[slotno] = SLRU_PAGE_EMPTY;
                continue;
            }

            /*
             * Hmm, we have (or may have) I/O operations acting on the page, so
             * we've got to wait for them to finish and then start again. This is
             * the same logic as in SlruSelectLRUPage.  If page is dirty,
             * just discard it without writing it
             */
            if (shared->page_status[slotno] == SLRU_PAGE_VALID) {
                shared->page_status[slotno] = SLRU_PAGE_EMPTY;
            } else {
                ctl->SimpleLruWaitIO(slotno);
                goto restart;
            }
        }

        shared->controlLock.UnLock();
    }

    /* Now we can remove the old segment(s) */
    CsnlogCtl(0)->SlruScanDirectory(SlruCtlData::SlruScanDirCbDeleteCutoff, &cutoffPage);

    ROCKS_LOG_DEBUG(log, "truncate CSN log oldestlsn %lu\n", oldestlsn);
}

void CSNLOGCtlData::TEST_Crash()
{
    for (int i = 0; i < NUM_CSNLOG_PARTITIONS; i++) {
        CsnlogCtl(i)->TEST_Crash();
    }
}

} // namespace ROCKSDB_NAMESPACE
