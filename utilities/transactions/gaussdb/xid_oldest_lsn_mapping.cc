#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"

#include <thread>

namespace ROCKSDB_NAMESPACE {

XidOldestLsnMapping::XidOldestLsnMapping(size_t ring_buffer_size_bits,
                                         size_t xid_step_size_bits)
    : ring_buffer_size_bits_(ring_buffer_size_bits),
      ring_buffer_size_(1ull << ring_buffer_size_bits),
      xid_step_size_bits_(xid_step_size_bits),
      xid_step_size_(1ull << xid_step_size_bits),
      xid_max_distance_(ring_buffer_size_ * xid_step_size_),
      xid_pos_mask_(ring_buffer_size_ - 1),
      xid_step_mask_(xid_step_size_ - 1) {
  xid_oldest_lsn_mappings_ = std::unique_ptr<std::atomic<SequenceNumber>[]>(
      new std::atomic<SequenceNumber>[ring_buffer_size_] {});
  for (uint32_t i = 0; i < ring_buffer_size_; i++) {
    xid_oldest_lsn_mappings_[i].store(InvalidLsn);
  }
}

XidOldestLsnMapping::~XidOldestLsnMapping() {}

uint32_t XidOldestLsnMapping::GetXidPos(Xid xid) const {
  return (xid >> xid_step_size_bits_) & xid_pos_mask_;
}

Xid XidOldestLsnMapping::MaxXidAtXidPosOfXid(Xid xid) const {
  return xid | xid_step_mask_;
}

Xid XidOldestLsnMapping::MinXidAtXidPosOfXid(Xid xid) const {
  return xid & (~xid_step_mask_);
}

bool XidOldestLsnMapping::XidPrecedes(Xid xid1, Xid xid2) const {
  if (xid1 <= xid2) {
    return true;
  }
  Xid maxXidAtXidPosOfXid2 = MaxXidAtXidPosOfXid(xid2);
  if (xid1 <= maxXidAtXidPosOfXid2) {
    return true;
  }
  return false;
}

bool XidOldestLsnMapping::XidRewind(Xid xid1, Xid xid2) const {
  return xid1 >= MinXidAtXidPosOfXid(xid2) + xid_max_distance_;
}

SequenceNumber XidOldestLsnMapping::GetOldestLsn() const {
  if (oldest_xid_.load() == kInvalidXid) {
    return InvalidLsn;
  }

  // never map xid to lsn before
  if (last_set_xid_.load() == kInvalidXid) {
    return InvalidLsn;
  }

  // oldestxid xid too old
  if (XidRewind(last_set_xid_.load(), oldest_xid_.load())) {
    return InvalidLsn;
  }

  // special case:
  // txn of oldestxid does not write to GaussdbTxnDB, so lsn on position of
  // oldestxid may equal to InvalidLsn.
  // try get lsn of last_set_xid which is safe
  // TODO(ljj): [Optimize] oldest_xid_ and last_set_xid_ may be advanced
  //            concurrently, retry some times to get bigger oldest lsn
  Xid oldest_xid = oldest_xid_.load();
  Xid last_set_xid = last_set_xid_.load();
  if (MaxXidAtXidPosOfXid(last_set_xid) < oldest_xid) {
    return xid_oldest_lsn_mappings_[GetXidPos(last_set_xid)].load();
  }
  return xid_oldest_lsn_mappings_[GetXidPos(oldest_xid)].load();
}

SequenceNumber XidOldestLsnMapping::GetOldestLsn(Xid xid) const {
  if (xid == kInvalidXid) {
    return InvalidLsn;
  }

  // never map xid to lsn before
  if (last_set_xid_.load() == kInvalidXid) {
    return InvalidLsn;
  }

  // xid too old
  if (XidRewind(last_set_xid_.load(), xid)) {
    return InvalidLsn;
  }

  // special case:
  // txn of xid does not write to GaussdbTxnDB, so lsn on position of
  // xid may equal to InvalidLsn.
  // try get lsn of last_set_xid which is safe
  // TODO(ljj): [Optimize] last_set_xid_ may be advanced
  //            concurrently, retry some times to get bigger oldest lsn
  uint32_t last_set_xid = last_set_xid_.load();
  if (MaxXidAtXidPosOfXid(last_set_xid) < xid) {
    return xid_oldest_lsn_mappings_[GetXidPos(last_set_xid)].load();
  }
  return xid_oldest_lsn_mappings_[GetXidPos(xid)].load();
}

void XidOldestLsnMapping::MapXidToLsn(Xid xid, SequenceNumber lsn) {
  if (xid == kInvalidXid || lsn < kMinUnCommittedSeq) {
    return;
  }

  Xid last_set_xid = last_set_xid_.load();
  if (last_set_xid != kInvalidXid && XidPrecedes(xid, last_set_xid)) {
    return;
  }

  Xid cur_setting_xid = cur_setting_xid_.load();
  if (cur_setting_xid != TagXid && XidPrecedes(xid, cur_setting_xid)) {
    return;
  }

  Xid tagXid = TagXid;
  while (!cur_setting_xid_.compare_exchange_strong(tagXid, xid)) {
    if (XidPrecedes(xid, TagXid)) {
      return;
    }

    tagXid = TagXid;
    std::this_thread::yield();
  }

  // double check
  last_set_xid = last_set_xid_.load();
  if (last_set_xid != kInvalidXid && XidPrecedes(xid, last_set_xid)) {
    [[maybe_unused]]bool ret = cur_setting_xid_.compare_exchange_strong(xid, TagXid);
    assert(ret);
    return;
  }

  if (XidRewind(xid, last_set_xid)) {
    for (uint32_t i = 0; i < ring_buffer_size_; i++) {
      xid_oldest_lsn_mappings_[i].store(lsn);
    }
  } else {
    if (last_set_xid == kInvalidXid) {
      xid_oldest_lsn_mappings_[0].store(lsn);
    }

    uint32_t last_pos = GetXidPos(last_set_xid);
    uint32_t cur_pos = GetXidPos(xid);
    if (cur_pos >= last_pos) {
      for (uint32_t pos = last_pos + 1; pos <= cur_pos; pos++) {
        xid_oldest_lsn_mappings_[pos].store(lsn);
      }
    } else {
      for (uint32_t pos = last_pos + 1; pos < ring_buffer_size_; pos++) {
        xid_oldest_lsn_mappings_[pos].store(lsn);
      }
      for (uint32_t pos = 0; pos <= cur_pos; pos++) {
        xid_oldest_lsn_mappings_[pos].store(lsn);
      }
    }
  }

  last_set_xid_.store(xid);
  // must return true
  [[maybe_unused]]bool ret = cur_setting_xid_.compare_exchange_strong(xid, TagXid);
  assert(ret);
}

void XidOldestLsnMapping::SetOldestXid(Xid oldest_xid) {
  Xid prev_oldest_xid = oldest_xid_.load();
  while (!oldest_xid_.compare_exchange_strong(prev_oldest_xid, oldest_xid)) {
    if (prev_oldest_xid > oldest_xid) {
      return;
    }
  }
  return;
}

Xid XidOldestLsnMapping::GetOldestXid() const { return oldest_xid_.load(); }

size_t XidOldestLsnMapping::GetRingBufferSize() const {
  return ring_buffer_size_;
}

size_t XidOldestLsnMapping::GetXidStepSize() const { return xid_step_size_; }

size_t XidOldestLsnMapping::GetXidMaxDistance() const {
  return xid_max_distance_;
}

}  // namespace ROCKSDB_NAMESPACE