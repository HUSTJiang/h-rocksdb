
#pragma once


#include <vector>

#include "util/string_util.h"
#include "rocksdb/file_system.h"
#include "rocksdb/status.h"

/*
 * Define SLRU segment size.
 * we make it 2048 pages by default, or 16MB.
 *
 * Note: slru.c currently assumes that segment file names will be twelve hex
 * digits.	This sets a lower bound on the segment size ( 4M transactions
 * for 64-bit TransactionIds).
 */
#define SLRU_PAGES_PER_SEGMENT 2048

/* Maximum length of an SLRU name */
#define SLRU_MAX_NAME_LENGTH 64

#define BLCKSZ          8192

/*
 * During SimpleLruFlush(), we will usually not need to write/fsync more
 * than one or two physical files, but we may need to write several pages
 * per file.  We can consolidate the I/O requests by leaving files open
 * until control returns to SimpleLruFlush().  This data structure remembers
 * which files are open.
 */
#define MAX_FLUSH_BUFFERS   16

/*
 * Page status codes.  Note that these do not include the "dirty" bit.
 * page_dirty can be TRUE only in the VALID or WRITE_IN_PROGRESS states;
 * in the latter case it implies that the page has been re-dirtied since
 * the write started.
 */
typedef enum {
    SLRU_PAGE_EMPTY,            /* buffer is not in use */
    SLRU_PAGE_READ_IN_PROGRESS, /* page is being read in */
    SLRU_PAGE_VALID,            /* page is valid and not being written */
    SLRU_PAGE_WRITE_IN_PROGRESS /* page is being written out */
} SlruPageStatus;

namespace ROCKSDB_NAMESPACE {

class RWLock {
    public:
        RWLock();
        // No coping allowed
        RWLock(const RWLock&) = delete;
        void operator=(const RWLock&) = delete;
        ~RWLock();

        void ReadLock();
        void WriteLock();
        void UnLock();
        bool TryReadLock();
    
    private:
        pthread_rwlock_t lock;
};

typedef FSRandomRWFile *WriteFileHandle;
typedef FSRandomAccessFile *ReadFileHandle;

typedef struct SlruFlushData
{
    int             num_files;      /* # files actually open */
    int64_t         segno[MAX_FLUSH_BUFFERS];       /* their log seg#s */
    WriteFileHandle file_handles[MAX_FLUSH_BUFFERS];    /* their file handle */
} SlruFlushData;

typedef struct SlruFlushData *SlruFlush;

/* Saved info for SlruReportIOError */
typedef enum
{
    SLRU_OPEN_FAILED,
    SLRU_SEEK_FAILED,
    SLRU_READ_FAILED,
    SLRU_WRITE_FAILED,
    SLRU_FSYNC_FAILED,
    SLRU_CLOSE_FAILED,
    SLRU_MAX_FAILED     // used to initialize slru_errcause
} SlruErrorCause;

/*
 * Shared-memory state
 */
typedef struct SlruSharedData {

    ~SlruSharedData();

    RWLock controlLock;

    /* Number of buffers managed by this SLRU structure */
    int num_slots;

    /*
     * Arrays holding info for each buffer slot.  Page number is undefined
     * when status is EMPTY, as is page_lru_count.
     */
    char **page_buffer;
    SlruPageStatus *page_status;
    bool *page_dirty;
    int64_t *page_number;
    int *page_lru_count;
    RWLock *buffer_locks;

    /* ----------
     * We mark a page "most recently used" by setting
     * 		page_lru_count[slotno] = ++cur_lru_count;
     * The oldest page is therefore the one with the highest value of
     * 		cur_lru_count - page_lru_count[slotno]
     * The counts will eventually wrap around, but this calculation still
     * works as long as no page's age exceeds INT_MAX counts.
     * ----------
     */
    int cur_lru_count;

    /*
     * latest_page_number is the page number of the current end of the log,
     * this is not critical data, since we use it only to avoid swapping out
     * the latest page.
     */
    int64_t latest_page_number;
} SlruSharedData;

typedef SlruSharedData *SlruShared;

/*
 * SlruCtlData is an unshared structure that points to the active information
 * in shared memory.
 */
typedef struct SlruCtlData {
friend class CSNLOGCtlData;
    ~SlruCtlData() {};

    static void SlruFilePath(char *path, const char *dir, int64_t segNo);
    static bool SlruFileIsValid(const char *path);
    static size_t SimpleLruShmemSize(int nslots);
    static bool SlruScanDirCbDeleteCutoff(SlruCtlData *ctl,
                                          const char *filename, int64_t segpage,
                                          const void *data,
                                          std::shared_ptr<Logger> logger);

    void SimpleLruInit(int nslots, const char *subdir,
                       std::shared_ptr<Logger> logger, Env *env);
    int SimpleLruZeroPage(int64_t pageno, bool *pbZeroPage = NULL);
    Status SimpleLruReadPage(int64_t pageno, bool write_ok, uint64_t lsn, int &slot);
    Status SimpleLruReadPage_ReadOnly(int64_t pageno, uint64_t lsn, int &slot);
    Status SimpleLruWritePage(int slotno);
    // Writes dirty pages to their segment files. When `sync_files` is false,
    // the caller must later fsync the returned segment numbers (see
    // SyncWrittenSegments) before the flush counts as durable.
    void SimpleLruFlush(bool checkpoint, bool sync_files = true,
                        std::vector<int64_t>* written_segments = nullptr);
    // Fsync each distinct segment file once. Multiple CSNLOG partitions share
    // segment files, so checkpoint flushes write all of them first and then
    // sync each file a single time instead of once per partition.
    Status SyncWrittenSegments(const std::vector<int64_t>& segments);
    void SimpleLruTruncate(int64_t cutoffPage);

    typedef bool (*SlruScanCallback)(SlruCtlData *ctl, const char *filename,
                                     int64_t segpage, const void *data,
                                     std::shared_ptr<Logger> log);
    Status SlruScanDirectory(SlruScanCallback callback, const void *data);
    void SimpleLruWaitIO(int slotno);
    
    void TEST_Crash();

private:
    std::shared_ptr<Logger> log;
    Env *env{nullptr};
    IOOptions io_opts;

    SlruSharedData *shared{nullptr};

    /*
    * This flag tells whether to fsync writes (true for pg_clog and multixact
    * stuff, false for pg_subtrans and pg_notify).
    */
    bool do_fsync;

    /*
    * Dir is set during SimpleLruInit and does not change thereafter. Since
    * it's always the same, it doesn't need to be in shared memory.
    */
    const char *Dir;

    Status SlruInternalWritePage(int slotno, SlruFlush fdata);
    bool SlruPhysicalReadPage(int64_t pageNo, int slotNo);
    bool SlruPhysicalWritePage(int64_t pageNo, int slotNo, SlruFlush fData);
    Status SlruReportIOError(int64_t pageNo);
    int SlruSelectLRUPage(int64_t pageno);
    inline void SetSlruErrAndCloseWriteFileHandle(SlruErrorCause errCause,
                                                  const IOStatus &ioStatus,
                                                  WriteFileHandle fileHandle,
                                                  bool close);
    inline void SetSlruErrAndCloseReadFileHandle(SlruErrorCause errCause,
                                                 const IOStatus &ioStatus,
                                                 ReadFileHandle fileHandle,
                                                 bool close);
    WriteFileHandle GetOpenedWriteFileHandle(const SlruFlushData *fData,
                                             const int64_t &segNo);
    WriteFileHandle OpenWriteFileHandle(const char *path);
    WriteFileHandle OpenSlruFile(const int64_t &segNo);
    ReadFileHandle OpenReadFileHandle(const char *path);
} SlruCtlData;

} // namespace ROCKSDB_NAMESPACE