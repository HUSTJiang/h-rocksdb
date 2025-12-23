#include "utilities/transactions/gaussdb/lsn_csn_log.h"

#include <mutex>
#include <sstream>

namespace ROCKSDB_NAMESPACE {

LsnCsnLog::LsnCsnLog() {}

LsnCsnLog::~LsnCsnLog() {}

Status LsnCsnLog::CSNLogSetCommitSeqNo(uint64_t *lsnarray, size_t arraylen,
                                       CommitSequenceNumber csn) {
  std::lock_guard<SpinMutex> lock(m_lock);

  for (size_t i = 0; i < arraylen; i++) {
    auto ret = m_mapping.emplace(lsnarray[i], csn);
    if (!ret.second) {
      ret.first->second = csn;
    }
  }

  return Status::OK();
}

Status LsnCsnLog::CSNLogGetCommitSeqNo(uint64_t lsn,
                                       CommitSequenceNumber &csn) {
  std::lock_guard<SpinMutex> lock(m_lock);

  auto iter = m_mapping.find(lsn);
  if (iter == m_mapping.end()) {
    assert(false);
    csn = COMMITSEQNO_INVALID;
  } else {
    csn = iter->second;
  }

  return Status::OK();
}

void LsnCsnLog::Init([[maybe_unused]]const char *dir, [[maybe_unused]]std::shared_ptr<Logger> logger) {
  return;
}

void LsnCsnLog::CSNLOGShmemInit([[maybe_unused]]const char *dir) { return; }
void LsnCsnLog::BootStrapCSNLOG(void) { return; }
void LsnCsnLog::StartupCSNLOG([[maybe_unused]]uint64_t lsn) { return; }

void LsnCsnLog::ShutdownCSNLOG(void) { return; }

void LsnCsnLog::CheckPointCSNLOG(void) { return; }

void LsnCsnLog::ExtendCSNLOG([[maybe_unused]]uint64_t newestlsn) { return; }

void LsnCsnLog::TruncateCSNLOG(uint64_t oldestlsn) {
  std::lock_guard<SpinMutex> lock(m_lock);

  m_oldestLsn = oldestlsn;
  auto iter = m_mapping.upper_bound(oldestlsn);
  m_mapping.erase(m_mapping.begin(), iter);
}

std::string LsnCsnLog::ToString() {
  std::lock_guard<SpinMutex> lock(m_lock);

  std::stringstream ss;
  for (auto &iter : m_mapping) {
    ss << iter.first << " -> " << iter.second << std::endl;
  }

  return ss.str();
}

}  // namespace ROCKSDB_NAMESPACE