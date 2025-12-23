#pragma once

#include <map>

#include "rocksdb/types.h"
#include "util/mutexlock.h"
#include "rocksdb/status.h"
#include "rocksdb/env.h"

namespace ROCKSDB_NAMESPACE {

constexpr CommitSequenceNumber COMMITSEQNO_INPROGRESS = 0x0UL;
constexpr CommitSequenceNumber COMMITSEQNO_ABORTED = 0x1UL;
constexpr CommitSequenceNumber COMMITSEQNO_FROZEN = 0x2UL;
constexpr CommitSequenceNumber COMMITSEQNO_FIRST_NORMAL = 0x3UL;

constexpr CommitSequenceNumber COMMITSEQNO_XID_INPROGRESS = (uint64_t)1 << 61;
constexpr CommitSequenceNumber COMMITSEQNO_COMMIT_INPROGRESS = (uint64_t)1 << 62;
constexpr CommitSequenceNumber COMMITSEQNO_SUBTRANS_BIT = (uint64_t)1 << 63;

constexpr CommitSequenceNumber COMMITSEQNO_INVALID = 0xFFFFFFFFFFFFFFFF;

constexpr CommitSequenceNumber COMMITSEQN_MY_OWN_WRITE = 0xFFFFFFFFFFFFFFFE;

constexpr CommitSequenceNumber MAX_COMMITSEQNO =
    ((uint64_t)1 << 60) - 1; /* First four bits reserved */

inline bool CSNIsValid(CommitSequenceNumber csn) {
  return csn != COMMITSEQNO_INVALID;
}

inline bool CSNIsInprogress(CommitSequenceNumber csn) {
  return csn == COMMITSEQNO_INPROGRESS ||
         (csn & COMMITSEQNO_XID_INPROGRESS) == COMMITSEQNO_XID_INPROGRESS;
}

inline bool CSNIsAborted(CommitSequenceNumber csn) {
  return csn == COMMITSEQNO_ABORTED;
}

inline bool CSNIsCommitting(CommitSequenceNumber csn) {
  return (csn & COMMITSEQNO_COMMIT_INPROGRESS) == COMMITSEQNO_COMMIT_INPROGRESS;
}

inline bool CSNIsSubtrans(CommitSequenceNumber csn) {
  return (csn & COMMITSEQNO_SUBTRANS_BIT) == COMMITSEQNO_SUBTRANS_BIT;
}

inline bool CSNIsFrozen(CommitSequenceNumber csn) {
  return csn == COMMITSEQNO_FROZEN;
}

inline bool CSNIsCommitted(CommitSequenceNumber csn) {
  return csn >= COMMITSEQNO_FROZEN && csn <= MAX_COMMITSEQNO;
}

inline CommitSequenceNumber GetCSN(CommitSequenceNumber csn) {
  return csn & MAX_COMMITSEQNO;
}

inline CommitSequenceNumber PackXidInProgress(Xid xid) {
  assert(xid <= MAX_COMMITSEQNO);
  return COMMITSEQNO_XID_INPROGRESS | xid;
}

inline Xid UnpackXidInProgress(CommitSequenceNumber csn) {
  assert((csn & COMMITSEQNO_XID_INPROGRESS) == COMMITSEQNO_XID_INPROGRESS);
  return csn & MAX_COMMITSEQNO;
}

inline CommitSequenceNumber PackXidAndCommitInProgress(Xid xid) {
  assert(xid <= MAX_COMMITSEQNO);
  return COMMITSEQNO_COMMIT_INPROGRESS | xid;
}

inline Xid UnpackXidCommitInProgress(CommitSequenceNumber csn) {
  assert(CSNIsCommitting(csn) && csn > MAX_COMMITSEQNO);
  return csn & MAX_COMMITSEQNO;
}

/*
 * map write log sequence number to commit sequence number
 */
class LsnCsnLog {
 public:
  LsnCsnLog();
  ~LsnCsnLog();

  Status CSNLogSetCommitSeqNo(uint64_t *lsnarray, size_t arraylen, CommitSequenceNumber csn);
  Status CSNLogGetCommitSeqNo(uint64_t lsn, CommitSequenceNumber &csn);

  void Init(const char *dir, std::shared_ptr<Logger> logger);
  void CSNLOGShmemInit(const char *dir);
  void BootStrapCSNLOG(void);
  void StartupCSNLOG(uint64_t lsn);
  void ShutdownCSNLOG(void);
  void CheckPointCSNLOG(void);
  void ExtendCSNLOG(uint64_t newestlsn);
  void TruncateCSNLOG(uint64_t oldestlsn);

  std::string ToString();

 private:
  SpinMutex m_lock;
  std::map<SequenceNumber, CommitSequenceNumber> m_mapping;
  SequenceNumber m_oldestLsn{kMinUnCommittedSeq};
};

}  // namespace ROCKSDB_NAMESPACE