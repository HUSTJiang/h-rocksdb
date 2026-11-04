#pragma once

#include <array>

#include "db/dbformat.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {

// Owned by one read/iterator. A sequence's final outcome never changes, but
// in-progress/committing/subtransaction states must always be reread. This is
// not a global CSNLOG cache and does not replace existing reader/Version pins.
class TerminalCSNCache {
 public:
  bool Lookup(SequenceNumber sequence, CommitSequenceNumber* csn) const {
    const auto& entry = entries_[sequence % entries_.size()];
    if (entry.sequence != sequence || entry.csn == COMMITSEQNO_INVALID)
      return false;
    *csn = entry.csn;
    return true;
  }
  void Insert(SequenceNumber sequence, CommitSequenceNumber csn) {
    if (CSNIsCommitted(csn) || CSNIsAborted(csn)) {
      entries_[sequence % entries_.size()] = {sequence, csn};
    }
  }

 private:
  struct Entry {
    SequenceNumber sequence = kMaxSequenceNumber;
    CommitSequenceNumber csn = COMMITSEQNO_INVALID;
  };
  std::array<Entry, 128> entries_{};
};

}  // namespace ROCKSDB_NAMESPACE
