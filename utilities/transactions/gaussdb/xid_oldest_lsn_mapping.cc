#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"

#include <thread>
#include "logging/logging.h"

namespace ROCKSDB_NAMESPACE {

#define LSN_STEP_SIZE (10000)
#define LSN_GET_UPPER_ONE(lsn) (((SequenceNumber)((lsn) + LSN_STEP_SIZE - 1) / LSN_STEP_SIZE) * LSN_STEP_SIZE)
bool LsnXidRangeMapping::Add(SequenceNumber endLsn, Xid xmax) {
  auto result = data_.emplace(endLsn, xmax);
  return result.second;
}

bool LsnXidRangeMapping::Remove(SequenceNumber endLsn) {
  return data_.erase(endLsn) > 0;
}

SequenceNumber LsnXidRangeMapping::FindOldestLsnAndCleanSelf(Xid oldestxmin, SequenceNumber lastSeq) {
  if (oldestxmin == kInvalidXid) {
    return kMinUnCommittedSeq;
  }
  std::lock_guard<std::mutex> lock(lock_);
  SequenceNumber candidate = kMinUnCommittedSeq;
  bool notLastOne = false;
  for (auto& pair : data_) {
    SequenceNumber end_lsn = pair.first;
    Xid xmax = pair.second;
    if (end_lsn > lastSeq) {
      break;
    }
    if (xmax < oldestxmin) {
      if (candidate != kMinUnCommittedSeq) {
        (void)Remove(candidate);
      }
      candidate = end_lsn;
    } else {
      break;
    }
  }
  return candidate;
}

void LsnXidRangeMapping::UpsertLsnAndXid(SequenceNumber lsn, Xid xid) {
  std::lock_guard<std::mutex> lock(lock_);
  SequenceNumber upperLsn = LSN_GET_UPPER_ONE(lsn);
  auto it = data_.find(upperLsn);
  if (it != data_.end()) {
    it->second = std::max(it->second, xid);
  } else {
    (void)Add(upperLsn, xid);
  }
}

XidOldestLsnMapping::XidOldestLsnMapping(const TransactionDBOptions& txn_db_options, std::shared_ptr<Logger> info_log)
  : get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback), last_compute_lsn(kMinUnCommittedSeq), info_log_(info_log) {}

XidOldestLsnMapping::~XidOldestLsnMapping() {}

SequenceNumber XidOldestLsnMapping::GetOldestLsn(SequenceNumber lastSeq, bool calc) {
  if (calc) {
    Xid oldestxmin = get_oldest_xid_callback_();
    last_compute_lsn = internal_map_.FindOldestLsnAndCleanSelf(oldestxmin, lastSeq);
    ROCKS_LOG_INFO(info_log_, "compute latest oldestlsn: %lu\n", last_compute_lsn);
  }
  return last_compute_lsn;
}

void XidOldestLsnMapping::MapXidToLsn(Xid xid, SequenceNumber lsn) {
  internal_map_.UpsertLsnAndXid(lsn, xid);
}

}  // namespace ROCKSDB_NAMESPACE
