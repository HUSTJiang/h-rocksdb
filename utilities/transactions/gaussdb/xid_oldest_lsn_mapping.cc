#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"

#include <thread>
#include "logging/logging.h"

namespace ROCKSDB_NAMESPACE {

bool LsnXidRangeMapping::Add(SequenceNumber endLsn, Xid xmax) {
  auto result = data_.emplace(endLsn, RangeState{xmax, endLsn});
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
  std::optional<SequenceNumber> previous_key;
  for (const auto& pair : data_) {
    const auto end_lsn = pair.first;
    const auto& range = pair.second;
    const auto known_end = use_observed_end_ ? range.observed_end : end_lsn;
    if (known_end > lastSeq || range.xmax >= oldestxmin) break;
    if (previous_key) Remove(*previous_key);
    previous_key = end_lsn;
    // A real data endpoint is inclusive; SnapshotChecker uses strict '<'.
    // Commit/prepare markers can provide the next published boundary. Never
    // claim a future sequence, or wait for a bucket that has not been filled.
    candidate = use_observed_end_ ? std::min(lastSeq, known_end + 1) : end_lsn;
  }
  if (use_observed_end_) {
    // Extending the retained last bucket with a new active XID cannot revoke
    // a prefix already proved safe under an earlier (older) PG xmin.
    proven_frontier_ = std::max(proven_frontier_, candidate);
    return proven_frontier_;
  }
  return candidate;
}

void LsnXidRangeMapping::UpsertLsnAndXid(SequenceNumber lsn, Xid xid) {
  std::lock_guard<std::mutex> lock(lock_);
  SequenceNumber upperLsn = ((lsn + lsn_step_ - 1) / lsn_step_) * lsn_step_;
  auto it = data_.find(upperLsn);
  if (it != data_.end()) {
    it->second.xmax = std::max(it->second.xmax, xid);
    it->second.observed_end = std::max(it->second.observed_end, lsn);
  } else {
    data_.emplace(upperLsn, RangeState{xid, lsn});
  }
}

XidOldestLsnMapping::XidOldestLsnMapping(const TransactionDBOptions& txn_db_options, std::shared_ptr<Logger> info_log)
  : get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback), last_compute_lsn(kMinUnCommittedSeq), info_log_(info_log) {}

XidOldestLsnMapping::~XidOldestLsnMapping() {}

SequenceNumber XidOldestLsnMapping::GetOldestLsn(SequenceNumber lastSeq, bool calc) {
  if (calc) {
    Xid oldestxmin = get_oldest_xid_callback_();
    const auto frontier =
        internal_map_.FindOldestLsnAndCleanSelf(oldestxmin, lastSeq);
    last_compute_lsn.store(frontier, std::memory_order_relaxed);
    ROCKS_LOG_DEBUG(info_log_, "compute latest oldestlsn: %lu\n", frontier);
  }
  return last_compute_lsn.load(std::memory_order_relaxed);
}

void XidOldestLsnMapping::MapXidToLsn(Xid xid, SequenceNumber lsn) {
  internal_map_.UpsertLsnAndXid(lsn, xid);
}

}  // namespace ROCKSDB_NAMESPACE
