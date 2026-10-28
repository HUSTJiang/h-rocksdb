#pragma once

#include <atomic>
#include <memory>
#include <limits>
#include <list>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/types.h"
#include "db/dbformat.h"
#include "rocksdb/utilities/transaction_db.h"

namespace ROCKSDB_NAMESPACE {

class LsnXidRangeMapping {
 public:
  LsnXidRangeMapping() = default;
  // Initialization only. The upper-bound/max-XID algorithm is unchanged.
  void SetLsnStepBeforeWrites(SequenceNumber step, bool observed_end = false) {
    lsn_step_ = step;
    use_observed_end_ = observed_end;
  }

  // Add element (key is endLsn)
  bool Add(SequenceNumber endLsn, Xid xmax);

  // Remove element by endLsn
  bool Remove(SequenceNumber endLsn);

  SequenceNumber FindOldestLsnAndCleanSelf(Xid oldestxmin, SequenceNumber lastSeq);

  void UpsertLsnAndXid(SequenceNumber lsn, Xid xid);

 private:
  SequenceNumber lsn_step_ = 10000;
  struct RangeState {
    Xid xmax;
    SequenceNumber observed_end;
  };
  bool use_observed_end_ = false;
  SequenceNumber proven_frontier_ = kMinUnCommittedSeq;
  std::map<SequenceNumber, RangeState> data_;
  std::mutex lock_;
};

class XidOldestLsnMapping {
 public:
  XidOldestLsnMapping(const TransactionDBOptions& txn_db_options, std::shared_ptr<Logger> info_log);
  ~XidOldestLsnMapping();

  SequenceNumber GetOldestLsn(SequenceNumber lastSeq, bool calc);
  void MapXidToLsn(Xid xid, SequenceNumber lsn);
  void SetLsnStepBeforeWrites(SequenceNumber step, bool observed_end = false) {
    internal_map_.SetLsnStepBeforeWrites(step, observed_end);
  }

private:
  std::function<Xid()> get_oldest_xid_callback_;
  LsnXidRangeMapping internal_map_;
  std::atomic<SequenceNumber> last_compute_lsn;
  std::shared_ptr<Logger> info_log_;
};

}  // namespace ROCKSDB_NAMESPACE
