/* -------------------------------------------------------------------------
 *
 * slru.c
 * Simple LRU buffering for transaction status logfiles
 *
 * We use a simple least-recently-used scheme to manage a pool of page
 * buffers.  Under ordinary circumstances we expect that write
 * traffic will occur mostly to the latest page (and to the just-prior
 * page, soon after a page transition).  Read traffic will probably touch
 * a larger span of pages, but in any case a fairly small number of page
 * buffers should be sufficient.  So, we just search the buffers using plain
 * linear search; there's no need for a hashtable or anything fancy.
 * The management algorithm is straight LRU except that we will never swap
 * out the latest page (since we know it's going to be hit again eventually).
 *
 * We use a control RWLock to protect the shared data structures, plus
 * per-buffer RWLocks that synchronize I/O for each buffer.  The control lock
 * must be held to examine or modify any shared state.  A process that is
 * reading in or writing out a page buffer does not hold the control lock,
 * only the per-buffer lock for the buffer it is working on.
 *
 * "Holding the control lock" means exclusive lock in all cases except for
 * SimpleLruReadPage_ReadOnly(); see comments for SlruRecentlyUsed() for
 * the implications of that.
 *
 * When initiating I/O on a buffer, we acquire the per-buffer lock exclusively
 * before releasing the control lock.  The per-buffer lock is released after
 * completing the I/O, re-acquiring the control lock, and updating the shared
 * state.  (Deadlock is not possible here, because we never try to initiate
 * I/O when someone else is already doing I/O on the same buffer.)
 * To wait for I/O to complete, release the control lock, acquire the
 * per-buffer lock in shared mode, immediately release the per-buffer lock,
 * reacquire the control lock, and then recheck state (since arbitrary things
 * could have happened while we didn't have the lock).
 *
 * As with the regular buffer manager, it is possible for another process
 * to re-dirty a page that is currently being written out.  This is handled
 * by re-setting the page's page_dirty flag.
 *
 * -------------------------------------------------------------------------
 */

#include <mutex>

#include "env/io_posix.h"
#include "logging/logging.h"
#include "rocksdb/io_status.h"
#include "utilities/transactions/csnlog/slru.h"

#define MAXPGPATH 1024
#define MAXIMUM_ALIGNOF 8

/*
 * Preferred alignment for disk I/O buffers.  On some CPUs, copies between
 * user space and kernel space are significantly faster if the user buffer
 * is aligned on a larger-than-MAXALIGN boundary.  Ideally this should be
 * a platform-dependent value, but for now we just hard-wire it.
 *
 * Direct I/O requires 512 byte alignment of buffers (32 byte is typical otherwise)
 */
#define ALIGNOF_BUFFER 512

#define TYPEALIGN(ALIGNVAL, LEN) (((uintptr_t)(LEN) + ((ALIGNVAL)-1)) & ~((uintptr_t)((ALIGNVAL)-1)))

#define MAXALIGN(LEN) TYPEALIGN(MAXIMUM_ALIGNOF, (LEN))
#define BUFFERALIGN(LEN) TYPEALIGN(ALIGNOF_BUFFER, (LEN))

namespace ROCKSDB_NAMESPACE {
RWLock::RWLock()
{
    int result = pthread_rwlock_init(&lock, nullptr);
    if (result != 0 && result != ETIMEDOUT && result != EBUSY) {
        fprintf(stderr, "pthread init: %s\n", errnoStr(result).c_str());
        abort();
    }
}

RWLock::~RWLock()
{
    int result = pthread_rwlock_destroy(&lock);
    if (result != 0 && result != ETIMEDOUT && result != EBUSY) {
        fprintf(stderr, "pthread destroy: %s\n", errnoStr(result).c_str());
        abort();
    }
}

void RWLock::ReadLock()
{
    int result = pthread_rwlock_rdlock(&lock);
    if (result != 0 && result != ETIMEDOUT && result != EBUSY) {
        fprintf(stderr, "pthread read lock: %s\n", errnoStr(result).c_str());
        abort();
    }
}

void RWLock::WriteLock()
{
    int result = pthread_rwlock_wrlock(&lock);
    if (result != 0 && result != ETIMEDOUT && result != EBUSY) {
        fprintf(stderr, "pthread write lock: %s\n", errnoStr(result).c_str());
        abort();
    }
}

void RWLock::UnLock()
{
    int result = pthread_rwlock_unlock(&lock);
    if (result != 0 && result != ETIMEDOUT && result != EBUSY) {
        fprintf(stderr, "pthread unlock: %s\n", errnoStr(result).c_str());
        abort();
    }
}

bool RWLock::TryReadLock()
{
    int result = pthread_rwlock_tryrdlock(&lock);

    if (result == 0) {
        return true;
    }
    if (result == EBUSY) {
        return false;
    }

    fprintf(stderr, "pthread try read lock: %s\n", errnoStr(result).c_str());
    abort();
    return false;
}

/*
 * Macro to mark a buffer slot "most recently used".  Note multiple evaluation
 * of arguments!
 *
 * The reason for the if-test is that there are often many consecutive
 * accesses to the same page (particularly the latest page).  By suppressing
 * useless increments of cur_lru_count, we reduce the probability that old
 * pages' counts will "wrap around" and make them appear recently used.
 *
 * We allow this code to be executed concurrently by multiple processes within
 * SimpleLruReadPage_ReadOnly().  As long as int reads and writes are atomic,
 * this should not cause any completely-bogus values to enter the computation.
 * However, it is possible for either cur_lru_count or individual
 * page_lru_count entries to be "reset" to lower values than they should have,
 * in case a process is delayed while it executes this macro.  With care in
 * SlruSelectLRUPage(), this does little harm, and in any case the absolute
 * worst possible consequence is a nonoptimal choice of page to evict.  The
 * gain from allowing concurrent reads of SLRU pages seems worth it.
 */
#define SlruRecentlyUsed(shared, slotno)                         \
    do {                                                         \
        int new_lru_count = (shared)->cur_lru_count;             \
        if (new_lru_count != (shared)->page_lru_count[slotno]) { \
            (shared)->cur_lru_count = ++new_lru_count;           \
            (shared)->page_lru_count[slotno] = new_lru_count;    \
        }                                                        \
    } while (0)

// initialize slru_errcause explicitly to avoid confusion
static thread_local SlruErrorCause slru_errcause = SLRU_MAX_FAILED;
static thread_local int slru_errno;
static thread_local IOStatus slru_error_status;

SlruSharedData::~SlruSharedData()
{
    this->controlLock.~RWLock();
    for (int i = 0; i < this->num_slots; i++) {
        this->buffer_locks[i].~RWLock();
    }
}

/*
 * Check whether path is a valid slru file or not
 */
bool SlruCtlData::SlruFileIsValid(const char *path)
{
  return (strlen(path) == 12) && (strspn(path, "0123456789ABCDEF") == 12);
}

/*
 * Construct simple lru segment file path
 */
void SlruCtlData::SlruFilePath(char *path, const char *dir, int64_t segNo)
{
  snprintf(path, MAXPGPATH, "%s/%04X%08X", dir, (uint32_t)((segNo) >> 32),
           (uint32_t)((segNo) & (int64_t)0xFFFFFFFF));
}

/*
 * Initialization of shared memory
 */
size_t SlruCtlData::SimpleLruShmemSize(int nslots)
{
    size_t sz;

    /* we assume nslots isn't so large as to risk overflow */
    sz = MAXALIGN(sizeof(SlruSharedData));
    sz += MAXALIGN(nslots * sizeof(char *));         /* page_buffer[] */
    sz += MAXALIGN(nslots * sizeof(SlruPageStatus)); /* page_status[] */
    sz += MAXALIGN(nslots * sizeof(bool));           /* page_dirty[] */
    sz += MAXALIGN(nslots * sizeof(int64_t));        /* page_number[] */
    sz += MAXALIGN(nslots * sizeof(int));            /* page_lru_count[] */
    sz += MAXALIGN(nslots * sizeof(RWLock));         /* buffer_locks[] */

    return BUFFERALIGN(sz) + BLCKSZ * nslots;
}

void SlruCtlData::SimpleLruInit(int nslots, const char *subdir, 
                                std::shared_ptr<Logger> logger, Env *envPtr)
{
    this->log = logger;
    this->env = envPtr;

    char *ptr = (char *)this->shared;

    this->shared = new (ptr)SlruSharedData();
    this->shared->num_slots = nslots;
    this->shared->cur_lru_count = 0;
    /* shared->latest_page_number will be set later */

    size_t offset = MAXALIGN(sizeof(SlruSharedData));
    this->shared->page_buffer = (char **)(ptr + offset);
    offset += MAXALIGN(nslots * sizeof(char *));
    this->shared->page_status = (SlruPageStatus *)(ptr + offset);
    offset += MAXALIGN(nslots * sizeof(SlruPageStatus));
    this->shared->page_dirty = (bool *)(ptr + offset);
    offset += MAXALIGN(nslots * sizeof(bool));
    this->shared->page_number = (int64_t *)(ptr + offset);
    offset += MAXALIGN(nslots * sizeof(int64_t));
    this->shared->page_lru_count = (int *)(ptr + offset);
    offset += MAXALIGN(nslots * sizeof(int));
    this->shared->buffer_locks = new (ptr + offset) RWLock[nslots];
    offset += MAXALIGN(nslots * sizeof(RWLock));

    ptr += BUFFERALIGN(offset);
    for (int slot = 0; slot < nslots; slot++) {
        this->shared->page_buffer[slot] = ptr;
        this->shared->page_status[slot] = SLRU_PAGE_EMPTY;
        this->shared->page_dirty[slot] = false;
        this->shared->page_lru_count[slot] = 0;
        ptr += BLCKSZ;
    }

    /*
     * Initialize the unshared control struct, including directory path. We
     * assume caller set PagePrecedes.
     */
    this->do_fsync = true; /* default behavior */
    this->Dir = subdir;
}

/*
 * Initialize (or reinitialize) a page to zeroes.
 *
 * The page is not actually written, just set up in shared memory.
 * The slot number of the new page is returned.
 *
 * Control lock must be held at entry, and will be held at exit.
 */
int SlruCtlData::SimpleLruZeroPage(int64_t pageno, bool *pbZeroPage)
{
    /* Outer loop handles restart if we must wait for someone else's I/O */
    for (;;) {
        /* Find a suitable buffer slot for the page */
        int slotno = SlruSelectLRUPage(pageno);

        /* Did we find the page in memory? */
        if (shared->page_number[slotno] == pageno && shared->page_status[slotno] != SLRU_PAGE_EMPTY) {
            /*
             * If page is being read in, we must wait for I/O complete and recheck.
             * If page is being written or valid, don't need to zero this page.
             */
            if (shared->page_status[slotno] == SLRU_PAGE_READ_IN_PROGRESS) {
                SimpleLruWaitIO(slotno);
                /* Now we must recheck state from the top */
                continue;
            } else {
                /* The page has been extended by someone, it's ready to use */
                if (pbZeroPage) {
                    *pbZeroPage = false;
                }

                SlruRecentlyUsed(shared, slotno);
                return slotno;
            }
        }

        /*
         * case 1: a free slot, or
         * case 2: an existing slot from victim page, or
         * case 3: an existing slot with the same pageno
         */
        if (!(shared->page_status[slotno] == SLRU_PAGE_EMPTY ||
            (shared->page_status[slotno] == SLRU_PAGE_VALID && !shared->page_dirty[slotno]))) {
            ROCKS_LOG_FATAL(log,
                "slru zero page under %s, page(%lld) in slot(%d) status(%d) | number(%lld) | dirty(%d) is wrong.",
                this->Dir, pageno, slotno, shared->page_status[slotno], shared->page_number[slotno],
                shared->page_dirty[slotno]);
            abort();
        }

        /* Mark the slot as containing this page */
        shared->page_number[slotno] = pageno;
        shared->page_status[slotno] = SLRU_PAGE_VALID;
        shared->page_dirty[slotno] = true;
        SlruRecentlyUsed(shared, slotno);

        /* Set the buffer to zeroes */
        memset(shared->page_buffer[slotno], 0, BLCKSZ);

        /*
         * Caution! When we do atomic action, we cannot do
         * anthing which can be intteruppted!
         * And during startup, we'd better not emit pg_log.
         */

        /* Assume this page is now the latest active page */
        shared->latest_page_number = pageno;

        return slotno;
    }
}

/*
 * Wait for any active I/O on a page slot to finish.
 *
 * Important points:
 * 1. This does not guarantee that new I/O hasn't been started before we return, though.
 * 2. In fact the slot might not even contain the same page anymore.
 *
 * Control lock must be held at entry, and will be held at exit.
 */
void SlruCtlData::SimpleLruWaitIO(int slotno)
{
    /* See notes at top of file */
    shared->controlLock.UnLock();
    shared->buffer_locks[slotno].ReadLock();
    shared->buffer_locks[slotno].UnLock();
    shared->controlLock.WriteLock();

    /*
     * If the slot is still in an io-in-progress state, then either someone
     * already started a new I/O on the slot, or a previous I/O failed and
     * neglected to reset the page state.  That shouldn't happen, really, but
     * it seems worth a few extra cycles to check and recover from it. We can
     * cheaply test for failure by seeing if the buffer lock is still held (we
     * assume that transaction abort would release the lock).
     */
    if (shared->page_status[slotno] == SLRU_PAGE_READ_IN_PROGRESS ||
        shared->page_status[slotno] == SLRU_PAGE_WRITE_IN_PROGRESS) {
        if (shared->buffer_locks[slotno].TryReadLock()) {
            /* indeed, the I/O must have failed */
            if (shared->page_status[slotno] == SLRU_PAGE_READ_IN_PROGRESS) {
                shared->page_status[slotno] = SLRU_PAGE_EMPTY;
            } else {
                shared->page_status[slotno] = SLRU_PAGE_VALID;
                shared->page_dirty[slotno] = true;
            }
            shared->buffer_locks[slotno].UnLock();
        }
    }
}

/*
 * Find a page in a shared buffer, reading it in if necessary.
 * The page number must correspond to an already-initialized page.
 *
 * If writeOk is true then it is OK to return a page that is in
 * WRITE_IN_PROGRESS state; it is the caller's responsibility to be sure
 * that modification of the page is safe.  If writeOk is false then we
 * will not return the page until it is not undergoing active I/O.
 *
 * The passed-in lsn is used only for error reporting.
 *
 * slot is the shared-buffer slot number now holding the page.
 * The buffer's LRU access info is updated.
 *
 * Return Status::OK() if there's no ERROR in page read, else return error status.
 *
 * Control lock must be held at entry, and will be held at exit.
 */
Status SlruCtlData::SimpleLruReadPage(int64_t pageNo, bool writeOk, uint64_t lsn, int &slot)
{
    /* Outer loop handles restart if we must wait for someone else's I/O */
    for (;;) {
        /* See if page already is in memory; if not, pick victim slot */
        int slotNo = SlruSelectLRUPage(pageNo);

        /* Did we find the page in memory? */
        if (shared->page_number[slotNo] == pageNo && shared->page_status[slotNo] != SLRU_PAGE_EMPTY) {
            /*
             * If page is still being read in, we must wait for I/O.  Likewise
             * if the page is being written and the caller said that's not OK.
             */
            if (shared->page_status[slotNo] == SLRU_PAGE_READ_IN_PROGRESS ||
                (shared->page_status[slotNo] == SLRU_PAGE_WRITE_IN_PROGRESS && !writeOk)) {
                SimpleLruWaitIO(slotNo);
                /* Now we must recheck state from the top */
                continue;
            }
            /* Otherwise, it's ready to use */
            SlruRecentlyUsed(shared, slotNo);

            slot = slotNo;
            return Status::OK();
        }

        /* We found no match; assert we selected a freeable slot */
        if (!(shared->page_status[slotNo] == SLRU_PAGE_EMPTY ||
            (shared->page_status[slotNo] == SLRU_PAGE_VALID && !shared->page_dirty[slotNo]))) {
            ROCKS_LOG_FATAL(log, "slru read page under %s, page(%lld) in slot(%d) status(%d) | dirty(%d) is wrong, lsn %lld",
                this->Dir, pageNo, slotNo, shared->page_status[slotNo], shared->page_dirty[slotNo], lsn);
            abort();
        }

        /* Mark the slot read-busy */
        shared->page_number[slotNo] = pageNo;
        shared->page_status[slotNo] = SLRU_PAGE_READ_IN_PROGRESS;
        shared->page_dirty[slotNo] = false;

        /* Acquire per-buffer lock (cannot deadlock, see notes at top) */
        shared->buffer_locks[slotNo].WriteLock();

        /* Release control lock while doing I/O */
        shared->controlLock.UnLock();

        /* Do the read */
        bool ok = SlruPhysicalReadPage(pageNo, slotNo);

        /* Re-acquire control lock and update page state */
        shared->controlLock.WriteLock();

        if (!(shared->page_number[slotNo] == pageNo && shared->page_status[slotNo] == SLRU_PAGE_READ_IN_PROGRESS &&
            !shared->page_dirty[slotNo])) {
            ROCKS_LOG_FATAL(log,
                "slru read page under %s, page(%lld) in slot(%d) status(%d) | number(%lld) | dirty(%d) is wrong, lsn %lld",
                this->Dir, pageNo, slotNo, shared->page_status[slotNo], shared->page_number[slotNo],
                shared->page_dirty[slotNo], lsn);
            abort();
        }

        shared->page_status[slotNo] = ok ? SLRU_PAGE_VALID : SLRU_PAGE_EMPTY;

        shared->buffer_locks[slotNo].UnLock();

        /* Now it's okay to ereport if we failed */
        if (!ok) {
            shared->controlLock.UnLock();
            return SlruReportIOError(pageNo);
        }
        SlruRecentlyUsed(shared, slotNo);

        slot = slotNo;
        return Status::OK();
    }
}

/*
 * Find a page in a shared buffer, reading it in if necessary.
 * The page number must correspond to an already-initialized page.
 * The caller must intend only read-only access to the page.
 *
 * The passed-in lsn is used only for error reporting.
 *
 * slot is the shared-buffer slot number now holding the page.
 * The buffer's LRU access info is updated.
 *
 * Return Status::OK() if there's no ERROR in page read, else return error status.
 *
 * Control lock must NOT be held at entry, but will be held at exit.
 * It is unspecified whether the lock will be shared or exclusive.
 */
Status SlruCtlData::SimpleLruReadPage_ReadOnly(int64_t pageno, uint64_t lsn, int &slot)
{
    /* Try to find the page while holding only shared lock */
    shared->controlLock.ReadLock();

    /* See if page is already in a buffer */
    for (int slotno = 0; slotno < shared->num_slots; slotno++) {
        if (shared->page_number[slotno] == pageno && shared->page_status[slotno] != SLRU_PAGE_EMPTY &&
            shared->page_status[slotno] != SLRU_PAGE_READ_IN_PROGRESS) {
            /* See comments for SlruRecentlyUsed macro */
            SlruRecentlyUsed(shared, slotno);

            slot = slotno;
            return Status::OK();
        }
    }

    /* No luck, so switch to normal exclusive lock and do regular read */
    shared->controlLock.UnLock();
    shared->controlLock.WriteLock();

    return SimpleLruReadPage(pageno, true, lsn, slot);
}

/*
 * Write a page from a shared buffer, if necessary.
 * Does nothing if the specified slot is not dirty.
 *
 * NOTE: only one write attempt is made here.  Hence, it is possible that
 * the page is still dirty at exit (if someone else re-dirtied it during
 * the write).  However, we *do* attempt a fresh write even if the page
 * is already being written; this is for checkpoints.
 *
 * Control lock must be held at entry, and will be held at exit.
 */
Status SlruCtlData::SlruInternalWritePage(int slotno, SlruFlush fdata)
{
    int64_t pageno = shared->page_number[slotno];
    bool ok = false;

    /* If a write is in progress, wait for it to finish */
    while (shared->page_status[slotno] == SLRU_PAGE_WRITE_IN_PROGRESS && shared->page_number[slotno] == pageno) {
        SimpleLruWaitIO(slotno);
    }

    /*
     * Do nothing if page is not dirty, or if buffer no longer contains the
     * same page we were called for.
     */
    if (!shared->page_dirty[slotno] || shared->page_status[slotno] != SLRU_PAGE_VALID ||
        shared->page_number[slotno] != pageno) {
        return Status::OK();
    }

    /*
     * Mark the slot write-busy, and clear the dirtybit.  After this point, a
     * transaction status update on this page will mark it dirty again.
     */
    shared->page_status[slotno] = SLRU_PAGE_WRITE_IN_PROGRESS;
    shared->page_dirty[slotno] = false;

    /* Acquire per-buffer lock (cannot deadlock, see notes at top) */
    shared->buffer_locks[slotno].WriteLock();

    /* Release control lock while doing I/O */
    shared->controlLock.UnLock();

    /* Do the write */
    ok = SlruPhysicalWritePage(pageno, slotno, fdata);

    /* If we failed, and we're in a flush, better close the files */
    if (!ok && (fdata != NULL)) {
        int i;

        for (i = 0; i < fdata->num_files; i++) {
            fdata->file_handles[i]->Close(io_opts, nullptr);
            delete fdata->file_handles[i];
            fdata->file_handles[i] = nullptr;
        }
    }

    /* Re-acquire control lock and update page state */
    shared->controlLock.WriteLock();

    if (!(shared->page_number[slotno] == pageno && shared->page_status[slotno] == SLRU_PAGE_WRITE_IN_PROGRESS)) {
        ROCKS_LOG_FATAL(log, "slru write page under %s, page(%lld) in slot(%d) status(%d) | number(%lld) | dirty(%d) is wrong",
            this->Dir, pageno, slotno, shared->page_status[slotno], shared->page_number[slotno],
            shared->page_dirty[slotno]);
        abort();
    }

    /* If we failed to write, mark the page dirty again */
    if (!ok) {
        shared->page_dirty[slotno] = true;
    }

    shared->page_status[slotno] = SLRU_PAGE_VALID;

    shared->buffer_locks[slotno].UnLock();

    /* Now it's okay to ereport if we failed */
    if (!ok) {
        shared->controlLock.UnLock();
        return SlruReportIOError(pageno);
    }

    return Status::OK();
}

/*
 * Wrapper of SlruInternalWritePage, for external callers.
 * fdata is always passed a NULL here.
 */
Status SlruCtlData::SimpleLruWritePage(int slotno)
{
    return SlruInternalWritePage(slotno, NULL);
}

/*
 * Physical read of a (previously existing) page into a buffer slot
 *
 * On failure, we cannot just ereport(ERROR) since caller has put state in
 * shared memory that must be undone.  So, we return FALSE and save enough
 * info in static variables to let SlruReportIOError make the report.
 *
 * For now, assume it's not worth keeping a file pointer open across
 * read/write operations.  We could cache one virtual file pointer ...
 */
bool SlruCtlData::SlruPhysicalReadPage(int64_t pageNo, int slotNo)
{
    int64_t segNo = pageNo / SLRU_PAGES_PER_SEGMENT;
    int rPageNo = pageNo % SLRU_PAGES_PER_SEGMENT;
    int offset = rPageNo * BLCKSZ;
    char path[MAXPGPATH];

    SlruFilePath(path, this->Dir, segNo);

    /*
     * In a crash-and-restart situation, it's possible for us to receive
     * commands to set the commit status of transactions whose bits are in
     * already-truncated segments of the commit log (see notes in
     * SlruPhysicalWritePage).  Hence, if we are InRecovery, allow the case
     * where the file doesn't exist, and return zeroes instead.
     */
    ReadFileHandle fh = OpenReadFileHandle(path);
    if (fh == nullptr) {
        if (errno != ENOENT) {
            SetSlruErrAndCloseReadFileHandle(SLRU_READ_FAILED, IOStatus::IOError(),
                                            fh, false);
            return false;
        }

        ROCKS_LOG_INFO(log, "file \"%s\" doesn't exist, zero page %lld in buffer",
                        path, pageNo);
        memset(shared->page_buffer[slotNo], 0, BLCKSZ);
        return true;
    }

    errno = 0;
    Slice slice;
    IOStatus s =
        fh->Read(offset, BLCKSZ, io_opts, &slice, shared->page_buffer[slotNo], nullptr);
    if (!s.ok()) {
        SetSlruErrAndCloseReadFileHandle(SLRU_READ_FAILED, s, fh, true);
        return false;
    }

    errno = 0;
    // close df using delete object
    delete fh;
    if (errno != 0) {
        SetSlruErrAndCloseReadFileHandle(SLRU_CLOSE_FAILED, IOStatus::IOError(),
                                        nullptr, false);
        return false;
    }

    return true;
}

/*
 * Physical write of a page from a buffer slot
 *
 * On failure, we cannot just ereport(ERROR) since caller has put state in
 * shared memory that must be undone.  So, we return FALSE and save enough
 * info in static variables to let SlruReportIOError make the report.
 *
 * For now, assume it's not worth keeping a file pointer open across
 * independent read/write operations.  We do batch operations during
 * SimpleLruFlush, though.
 *
 * fData is NULL for a standalone write, pointer to open-file info during
 * SimpleLruFlush.
 */
bool SlruCtlData::SlruPhysicalWritePage(int64_t pageNo, int slotNo, SlruFlush fData)
{
    int64_t segNo = pageNo / SLRU_PAGES_PER_SEGMENT;
    int rPageNo = pageNo % SLRU_PAGES_PER_SEGMENT;
    int offset = rPageNo * BLCKSZ;
    WriteFileHandle fh = nullptr;

    /*
     * During a Flush, we may already have the desired file open.
     */
    fh = GetOpenedWriteFileHandle(fData, segNo);

    if (fh == nullptr) {
        // If the file doesn't already exist, we should create it.
        fh = OpenSlruFile(segNo);
        if (fh == nullptr) {
            return false;
        }

        if (fData != NULL) {
            if (fData->num_files < MAX_FLUSH_BUFFERS) {
                fData->file_handles[fData->num_files] = fh;
                fData->segno[fData->num_files] = segNo;
                fData->num_files++;
            } else {
                /*
                 * In the unlikely event that we exceed MAX_FLUSH_BUFFERS,
                 * fall back to treating it as a standalone write.
                 */
                fData = NULL;
            }
        }
    }

    errno = 0;
    IOStatus s = fh->Write(
        offset, Slice(shared->page_buffer[slotNo], BLCKSZ), io_opts, nullptr);
    if (!s.ok()) {
        /* if write didn't set errno, assume problem is no disk space */
        errno = (errno == 0 ? ENOSPC : errno);
        SetSlruErrAndCloseWriteFileHandle(SLRU_WRITE_FAILED, s, fh, fData == NULL);
        return false;
    }

    /*
     * If not part of Flush, need to fsync now.  We assume this happens
     * infrequently enough that it's not a performance issue.
     */
    if (fData == NULL) {
        if (this->do_fsync) {
            s = fh->Fsync(io_opts, nullptr);
            if (!s.ok()) {
                SetSlruErrAndCloseWriteFileHandle(SLRU_FSYNC_FAILED, s, fh, true);
                return false;
            }
        }
        
        s = fh->Close(io_opts, nullptr);
        if (!s.ok()) {
            SetSlruErrAndCloseWriteFileHandle(SLRU_CLOSE_FAILED, s, fh, false);
            return false;
        }
        delete fh;
    }

    return true;
}

WriteFileHandle SlruCtlData::OpenWriteFileHandle(const char *path)
{
    std::string filePath(path);

    const std::shared_ptr<FileSystem> &fs = env->GetFileSystem();
    // Because Posix Env's NewRandomRWFile() will fail if the file doesn't exist,
    // create file if not exists. All CSNLOG partitions share one directory and
    // many of them can write different pages of the same segment file, so the
    // existence check and creation must be serialized: NewWritableFile opens
    // with O_TRUNC and could otherwise discard a page another thread has just
    // written through a different descriptor.
    IOStatus s;
    {
        static std::mutex create_mutex;
        std::lock_guard<std::mutex> create_lock(create_mutex);
        s = fs->FileExists(path, IOOptions(), nullptr);
        if (s.IsNotFound()) {
            std::unique_ptr<FSWritableFile> tmp;
            s = fs->NewWritableFile(filePath, FileOptions(), &tmp, nullptr);
            if (!s.ok()) {
                SetSlruErrAndCloseWriteFileHandle(SLRU_OPEN_FAILED, s, nullptr,
                                                  false);
                return nullptr;
            }
            tmp->Close(IOOptions(), nullptr);
        } else if (!s.ok()) {
            SetSlruErrAndCloseWriteFileHandle(SLRU_OPEN_FAILED, s, nullptr, false);
            return nullptr;
        }
    }

    std::unique_ptr<FSRandomRWFile> file;
    // TODO(ljj): maybe use non-default FileOptions for optimizing performance
    s = fs->NewRandomRWFile(filePath, FileOptions(), &file, nullptr);
    if (!s.ok()) {
        SetSlruErrAndCloseWriteFileHandle(SLRU_OPEN_FAILED, s, nullptr, false);
        return nullptr;
    }

    return file.release();
}

ReadFileHandle SlruCtlData::OpenReadFileHandle(const char *path)
{
    std::string filePath(path);

    const std::shared_ptr<FileSystem> &fs = env->GetFileSystem();
    std::unique_ptr<FSRandomAccessFile> file;
    // TODO(ljj): maybe use non-default FileOptions for optimizing performance
    IOStatus s =
        fs->NewRandomAccessFile(filePath, FileOptions(), &file, nullptr);
    if (!s.ok()) {
        SetSlruErrAndCloseReadFileHandle(SLRU_OPEN_FAILED, s, nullptr, false);
        return nullptr;
    }

    return file.release();
}

WriteFileHandle SlruCtlData::OpenSlruFile(const int64_t &segNo)
{
    /*
     * If the file doesn't already exist, we should create it.  It is
     * possible for this to need to happen when writing a page that's not
     * first in its segment; we assume the OS can cope with that. (Note:
     * it might seem that it'd be okay to create files only when
     * SimpleLruZeroPage is called for the first page of a segment.
     * However, if after a crash and restart the REDO logic elects to
     * replay the log from a checkpoint before the latest one, then it's
     * possible that we will get commands to set transaction status of
     * transactions that have already been truncated from the commit log.
     * Easiest way to deal with that is to accept references to
     * nonexistent files here and in SlruPhysicalReadPage.)
     *
     * Note: it is possible for more than one backend to be executing this
     * code simultaneously for different pages of the same file. Hence,
     * don't use O_EXCL or O_TRUNC or anything like that.
     */
    char path[MAXPGPATH];
    SlruFilePath(path, this->Dir, segNo);

    return OpenWriteFileHandle(path);
}

WriteFileHandle SlruCtlData::GetOpenedWriteFileHandle(
    const SlruFlushData *fData, const int64_t &segNo)
{
    if (fData != NULL) {
        for (int i = 0; i < fData->num_files; i++) {
            if (fData->segno[i] == segNo) {
                return fData->file_handles[i];
            }
        }
    }
    return nullptr;
}


inline void SlruCtlData::SetSlruErrAndCloseWriteFileHandle(SlruErrorCause errCause,
                                                           const IOStatus &ioStatus,
                                                           WriteFileHandle fileHandle,
                                                           bool close)
{
    slru_errcause = errCause;
    slru_errno = errno;
    slru_error_status = ioStatus;
    if (close) {
        fileHandle->Close(io_opts, nullptr);
    }
    delete fileHandle;
}

inline void SlruCtlData::SetSlruErrAndCloseReadFileHandle(SlruErrorCause errCause,
                                                          const IOStatus &ioStatus,
                                                          ReadFileHandle fileHandle,
                                                          bool close)
{
    slru_errcause = errCause;
    slru_errno = errno;
    slru_error_status = ioStatus;
    if (close) {
        delete fileHandle;
    }
}

/*
 * Issue the error message after failure of SlruPhysicalReadPage or
 * SlruPhysicalWritePage.  Call this after cleaning up shared-memory state.
 */
Status SlruCtlData::SlruReportIOError(int64_t pageNo)
{
    int64_t segno = pageNo / SLRU_PAGES_PER_SEGMENT;
    int rPageNo = pageNo % SLRU_PAGES_PER_SEGMENT;
    int offset = rPageNo * BLCKSZ;
    char path[MAXPGPATH];

    SlruFilePath(path, this->Dir, segno);

    errno = slru_errno;
    switch (slru_errcause) {
        case SLRU_OPEN_FAILED:
            ROCKS_LOG_ERROR(log, "Could not open file \"%s\": %m.", path);
            return slru_error_status;
            break;
        case SLRU_SEEK_FAILED:
            ROCKS_LOG_ERROR(log, "Could not seek in file \"%s\" to offset %u: %m.", path, offset);
            return slru_error_status;
            break;
        case SLRU_READ_FAILED:
            ROCKS_LOG_ERROR(log, "Could not read from file \"%s\" at offset %u: %m.", path, offset);
            return slru_error_status;
            break;
        case SLRU_WRITE_FAILED:
            ROCKS_LOG_ERROR(log, "Could not write to file \"%s\" at offset %u: %m.", path, offset);
            return slru_error_status;
            break;
        case SLRU_FSYNC_FAILED:
            ROCKS_LOG_ERROR(log, "Could not fsync file \"%s\": %m.", path);
            return slru_error_status;
            break;
        case SLRU_CLOSE_FAILED:
            ROCKS_LOG_ERROR(log, "Could not close file \"%s\": %m.", path);
            return slru_error_status;
            break;
        default:
            /* can't get here, we trust */
            ROCKS_LOG_ERROR(log, "unrecognized simple LRU error cause: %d", (int)slru_errcause);
            return Status::InvalidArgument("unrecognized LRU error cause");
            break;
    }
}

/*
 * Select the slot to re-use when we need a free slot.
 *
 * The target page number is passed because we need to consider the
 * possibility that some other process reads in the target page while
 * we are doing I/O to free a slot.  Hence, check or recheck to see if
 * any slot already holds the target page, and return that slot if so.
 * Thus, the returned slot is *either* a slot already holding the pageno
 * (could be any state except EMPTY), *or* a freeable slot (state EMPTY
 * or CLEAN).
 *
 * Control lock must be held at entry, and will be held at exit.
 */
int SlruCtlData::SlruSelectLRUPage(int64_t pageNo)
{
    /* Outer loop handles restart after I/O */
    for (;;) {
        int bestValidSlot = 0;
        int bestValidDelta = -1;
        int bestInvalidSlot = 0;
        int bestInvalidDelta = -1;
        int64_t bestValidPageNumber = 0;

        /* See if page already has a buffer assigned */
        for (int slotNo = 0; slotNo < shared->num_slots; slotNo++) {
            if (shared->page_number[slotNo] == pageNo && shared->page_status[slotNo] != SLRU_PAGE_EMPTY)
                return slotNo;
        }

        /*
         * If we find any EMPTY slot, just select that one. Else choose a
         * victim page to replace.  We normally take the least recently used
         * valid page, but we will never take the slot containing
         * latest_page_number, even if it appears least recently used.  We
         * will select a slot that is already I/O busy only if there is no
         * other choice: a read-busy slot will not be least recently used once
         * the read finishes, and waiting for an I/O on a write-busy slot is
         * inferior to just picking some other slot.  Testing shows the slot
         * we pick instead will often be clean, allowing us to begin a read at
         * once.
         *
         * Normally the page_lru_count values will all be different and so
         * there will be a well-defined LRU page.  But since we allow
         * concurrent execution of SlruRecentlyUsed() within
         * SimpleLruReadPage_ReadOnly(), it is possible that multiple pages
         * acquire the same lru_count values.  In that case we break ties by
         * choosing the furthest-back page.
         *
         * Notice that this next line forcibly advances cur_lru_count to a
         * value that is certainly beyond any value that will be in the
         * page_lru_count array after the loop finishes.  This ensures that
         * the next execution of SlruRecentlyUsed will mark the page newly
         * used, even if it's for a page that has the current counter value.
         * That gets us back on the path to having good data when there are
         * multiple pages with the same lru_count.
         */
        int curCount = (shared->cur_lru_count)++;
        for (int slotNo = 0; slotNo < shared->num_slots; slotNo++) {
            if (shared->page_status[slotNo] == SLRU_PAGE_EMPTY) {
                return slotNo;
            }
            int thisDelta = curCount - shared->page_lru_count[slotNo];
            if (thisDelta < 0) {
                /*
                 * Clean up in case shared updates have caused curCount
                 * increments to get "lost".  We back off the page counts,
                 * rather than trying to increase curCount, to avoid any
                 * question of infinite loops or failure in the presence of
                 * wrapped-around counts.
                 */
                shared->page_lru_count[slotNo] = curCount;
                thisDelta = 0;
            }
            int64_t thisPageNumber = shared->page_number[slotNo];
            if (thisPageNumber == shared->latest_page_number) {
                continue;
            }
            if (shared->page_status[slotNo] == SLRU_PAGE_VALID) {
                if (thisDelta > bestValidDelta ||
                    (thisDelta == bestValidDelta && thisPageNumber < bestValidPageNumber)) {
                    bestValidSlot = slotNo;
                    bestValidDelta = thisDelta;
                    bestValidPageNumber = thisPageNumber;
                }
            } else {
                if (thisDelta > bestInvalidDelta ||
                    (thisDelta == bestInvalidDelta && thisPageNumber < bestValidPageNumber)) {
                    bestInvalidSlot = slotNo;
                    bestInvalidDelta = thisDelta;
                }
            }
        }

        /*
         * If all pages (except possibly the latest one) are I/O busy, we'll
         * have to wait for an I/O to complete and then retry.  In that
         * unhappy case, we choose to wait for the I/O on the least recently
         * used slot, on the assumption that it was likely initiated first of
         * all the I/Os in progress and may therefore finish first.
         */
        if (bestValidDelta < 0) {
            SimpleLruWaitIO(bestInvalidSlot);
            continue;
        }

        /*
         * If the selected page is clean, we're set.
         */
        if (!shared->page_dirty[bestValidSlot]) {
            return bestValidSlot;
        }


        /*
         * Write the page.
         */
        SlruInternalWritePage(bestValidSlot, NULL);

        /*
         * Now loop back and try again.  This is the easiest way of dealing
         * with corner cases such as the victim page being re-dirtied while we
         * wrote it.
         */
    }
}

/*
 * Set all pages to clean, then SimpleLruFlush will do nothing to mock csnlog crash
 */
void SlruCtlData::TEST_Crash()
{
    shared->controlLock.WriteLock();

    for (int slotno = 0; slotno < shared->num_slots; slotno++) {
        shared->page_dirty[slotno] = false;
    }

    shared->controlLock.UnLock();
}

/*
 * Flush dirty pages to disk during checkpoint or database shutdown
 */
void SlruCtlData::SimpleLruFlush(bool checkpoint, bool sync_files,
                                 std::vector<int64_t>* written_segments)
{
    SlruFlushData fdata;
    int slotno;
    int64_t pageno = 0;
    int i;
    bool ok = false;

    /*
     * Find and write dirty pages
     */
    fdata.num_files = 0;

    shared->controlLock.WriteLock();

    for (slotno = 0; slotno < shared->num_slots; slotno++) {
        SlruInternalWritePage(slotno, &fdata);

        /*
         * When called during a checkpoint, we cannot assert that the slot is
         * clean now, since another process might have re-dirtied it already.
         * That's okay.
         */
        if (!(checkpoint || shared->page_status[slotno] == SLRU_PAGE_EMPTY ||
            (shared->page_status[slotno] == SLRU_PAGE_VALID && !shared->page_dirty[slotno]))) {
            assert(0);
        }
    }

    shared->controlLock.UnLock();

    if (written_segments != nullptr) {
        written_segments->insert(written_segments->end(), fdata.segno,
                                 fdata.segno + fdata.num_files);
    }

    /*
     * Now fsync and close any files that were open
     */
    ok = true;
    for (i = 0; i < fdata.num_files; i++) {
        if (sync_files && this->do_fsync) {
            IOStatus s = fdata.file_handles[i]->Fsync(IOOptions(), nullptr);
            if (!s.ok()) {
                slru_errcause = SLRU_FSYNC_FAILED;
                slru_error_status = s;
                pageno = fdata.segno[i] * SLRU_PAGES_PER_SEGMENT;
                ok = false;
            }
        }

        IOStatus s = fdata.file_handles[i]->Close(io_opts, nullptr);
        if (!s.ok()) {
            slru_errcause = SLRU_CLOSE_FAILED;
            slru_errno = errno;
            slru_error_status = IOStatus::IOError();
            pageno = fdata.segno[i] * SLRU_PAGES_PER_SEGMENT;
            ok = false;
        }
        delete fdata.file_handles[i];
    }
    if (!ok) {
        SlruReportIOError(pageno);
    }
}

Status SlruCtlData::SyncWrittenSegments(const std::vector<int64_t>& segments)
{
    if (!this->do_fsync) {
        return Status::OK();
    }
    for (int64_t segNo : segments) {
        char path[MAXPGPATH];
        SlruFilePath(path, this->Dir, segNo);
        WriteFileHandle fh = OpenWriteFileHandle(path);
        if (fh == nullptr) {
            return SlruReportIOError(segNo * SLRU_PAGES_PER_SEGMENT);
        }
        IOStatus s = fh->Fsync(io_opts, nullptr);
        if (!s.ok()) {
            // This helper closes and deletes fh.
            SetSlruErrAndCloseWriteFileHandle(SLRU_FSYNC_FAILED, s, fh, true);
            return SlruReportIOError(segNo * SLRU_PAGES_PER_SEGMENT);
        }
        s = fh->Close(io_opts, nullptr);
        if (!s.ok()) {
            SetSlruErrAndCloseWriteFileHandle(SLRU_CLOSE_FAILED, s, fh, false);
            return SlruReportIOError(segNo * SLRU_PAGES_PER_SEGMENT);
        }
        delete fh;
    }
    return Status::OK();
}

/*
 * Remove all segments before the one holding the passed page number
 */
void SlruCtlData::SimpleLruTruncate(int64_t cutoffPage)
{
    int64_t slotno;

    /*
     * The cutoff point is the start of the segment containing cutoffPage.
     */
    cutoffPage -= cutoffPage % SLRU_PAGES_PER_SEGMENT;

    /*
     * Scan shared memory and remove any pages preceding the cutoff page, to
     * ensure we won't rewrite them later.  (Since this is normally called in
     * or just after a checkpoint, any dirty pages should have been flushed
     * already ... we're just being extra careful here.)
     */
    shared->controlLock.WriteLock();

restart:

    /*
     * While we are holding the lock, make an important safety check: the
     * planned cutoff point must be <= the current endpoint page. Otherwise we
     * have already wrapped around, and proceeding with the truncation would
     * risk removing the current segment.
     */
    if (shared->latest_page_number < cutoffPage) {
        shared->controlLock.UnLock();
        ROCKS_LOG_WARN(log, "could not truncate directory \"%s\": apparent wraparound", this->Dir);
        return;
    }

    for (slotno = 0; slotno < shared->num_slots; slotno++) {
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
         * the same logic as in SlruSelectLRUPage.  (XXX if page is dirty,
         * wouldn't it be OK to just discard it without writing it?  For now,
         * keep the logic the same as it was.)
         */
        if (shared->page_status[slotno] == SLRU_PAGE_VALID)
            SlruInternalWritePage(slotno, NULL);
        else
            SimpleLruWaitIO(slotno);
        goto restart;
    }

    shared->controlLock.UnLock();

    ROCKS_LOG_DEBUG(log, "remove old segments(<%lld) under %s", cutoffPage, this->Dir);

    /* Now we can remove the old segment(s) */
    SlruScanDirectory(SlruScanDirCbDeleteCutoff, &cutoffPage);
}

/*
 * SlruScanDirectory callback.
 * This callback deletes segments prior to the one passed in as "data".
 */
bool SlruCtlData::SlruScanDirCbDeleteCutoff(SlruCtlData *ctl,
                                            const char *filename,
                                            int64_t segpage, const void *data,
                                            std::shared_ptr<Logger> logger) {
  char path[MAXPGPATH];
  int64_t cutoffPage = *(int64_t *)data;

  if (segpage < cutoffPage) {
    snprintf(path, MAXPGPATH, "%s/%s", ctl->Dir, filename);

    ROCKS_LOG_DEBUG(logger, "removing file \"%s\"", path);
    unlink(path);
  }

  return false; /* keep going */
}

/*
 * Scan the SimpleLRU directory and apply a callback to each file found in it.
 *
 * If the callback returns true, the scan is stopped.  The last return value
 * from the callback is returned.
 *
 * Note that the ordering in which the directory is scanned is not guaranteed.
 *
 * Note that no locking is applied.
 */
Status SlruCtlData::SlruScanDirectory(SlruScanCallback callback, const void *data)
{
    const std::shared_ptr<FileSystem> &fs = env->GetFileSystem();
    
    std::vector<std::string> csn_seg_filenames;
    IOStatus io_s = fs->GetChildren(this->Dir, io_opts, &csn_seg_filenames, nullptr);

    if (!io_s.ok())  {
        return io_s;
    }

    if (csn_seg_filenames.empty()) {
        return IOStatus::OK();
    }

    for (const auto &csn_seg_filename : csn_seg_filenames) {
        const char *csn_seg_filename_str = csn_seg_filename.c_str();
        if (SlruFileIsValid(csn_seg_filename_str)) {
            int64_t segno = (int64_t)strtoul(csn_seg_filename_str, NULL, 16);
            int64_t segpage = segno * SLRU_PAGES_PER_SEGMENT;

            ROCKS_LOG_DEBUG(log, "SlruScanDirectory invoking callback on %s/%s", this->Dir, csn_seg_filename_str);
            if (callback(this, csn_seg_filename_str, segpage, data, log)) {
                break;
            }
        }
    }

    return IOStatus::OK();
}

} // namespace ROCKSDB_NAMESPACE
