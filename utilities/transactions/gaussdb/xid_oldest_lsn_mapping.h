#pragma once

#include <atomic>
#include <memory>
#include <limits>

#include "rocksdb/types.h"
#include "db/dbformat.h"

namespace ROCKSDB_NAMESPACE {

class XidOldestLsnMapping {
 public:
  XidOldestLsnMapping(size_t ring_buffer_size_bits, size_t xid_step_size_bits);
  ~XidOldestLsnMapping();

  SequenceNumber GetOldestLsn() const;
  SequenceNumber GetOldestLsn(Xid xid) const;
  void MapXidToLsn(Xid xid, SequenceNumber lsn);

  void SetOldestXid(Xid oldest_xid);
  Xid GetOldestXid() const;

  size_t GetRingBufferSize() const;
  size_t GetXidStepSize() const;
  size_t GetXidMaxDistance() const;

  Xid MaxXidAtXidPosOfXid(Xid xid) const;
  Xid MinXidAtXidPosOfXid(Xid xid) const;
  
 private:
  uint32_t GetXidPos(Xid xid) const;

  bool XidPrecedes(Xid xid1, Xid xid2) const;
  bool XidRewind(Xid xid1, Xid xid2) const;

  static constexpr Xid TagXid = std::numeric_limits<Xid>::max();
  static constexpr SequenceNumber InvalidLsn = kMaxSequenceNumber;

  [[maybe_unused]] const size_t ring_buffer_size_bits_;
  const size_t ring_buffer_size_;
  // store xid->oldest_lsn mapping every 1 << xid_step_size_bits_ xids
  const size_t xid_step_size_bits_;
  const size_t xid_step_size_;
  // Xid ring buffer can construct ring_buffer_size_ * xid_step_size_ mappings
  const size_t xid_max_distance_;
  const size_t xid_pos_mask_;
  const size_t xid_step_mask_;

  std::unique_ptr<std::atomic<SequenceNumber>[]>  xid_oldest_lsn_mappings_;
  std::atomic<Xid> oldest_xid_ = kInvalidXid;
  std::atomic<Xid> last_set_xid_ = kInvalidXid;
  std::atomic<Xid> cur_setting_xid_ = TagXid;
};

}  // namespace ROCKSDB_NAMESPACE