#include <gtest/gtest.h>

#include "port/stack_trace.h"
#include "util/random.h"
#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"

namespace ROCKSDB_NAMESPACE {

TEST(XidOldestLsnMappingTest, Basic) {
  XidOldestLsnMapping mapping(15, 6);
  Random64 xid_step(100);

  std::vector<std::pair<Xid, SequenceNumber>> mappings;
  auto checkFn = [&mapping, &mappings]() {
    if (mappings.empty()) {
      return;
    }

    Xid max_xid = mappings.back().first;
    Xid xid_start = max_xid >= mapping.GetXidMaxDistance()
                        ? max_xid - mapping.GetXidMaxDistance()
                        : 1;

    for (auto iter : mappings) {
      xid_start =
          xid_start == 1 ? 1 : mapping.MaxXidAtXidPosOfXid(xid_start) + 1;
      if (iter.first < xid_start) {
        continue;
      }
      Xid xid_end = mapping.MaxXidAtXidPosOfXid(iter.first);
      for (Xid tmp = xid_start; tmp <= xid_end; tmp++) {
        ASSERT_EQ(mapping.GetOldestLsn(tmp), iter.second)
            << tmp << ":" << iter.second;
      }
      xid_start = xid_end + 1;
    }
  };

  Xid distance = mapping.GetXidMaxDistance() >> 4;
  Xid xid_start = 1;
  // make xid mapping ring buffer rewind
  Xid xid_end = mapping.GetXidMaxDistance() * 2;
  for (SequenceNumber lsn = kMinUnCommittedSeq; xid_start < xid_end; lsn++) {
    Xid step = mapping.GetXidStepSize() + xid_step.Uniform(distance);
    Xid next_xid = xid_start + step;
    mapping.MapXidToLsn(next_xid, lsn);
    mappings.emplace_back(std::make_pair(next_xid, lsn));
    ASSERT_NO_FATAL_FAILURE(checkFn())
        << xid_start << " " << next_xid << " " << lsn;

    Xid oldest_xid = xid_start + xid_step.Uniform(step);
    mapping.SetOldestXid(oldest_xid);
    ASSERT_EQ(mapping.GetOldestXid(), oldest_xid);
    if (oldest_xid <= mapping.MaxXidAtXidPosOfXid(xid_start) &&
        xid_start != 1) {
      ASSERT_EQ(mapping.GetOldestLsn(), lsn - 1);
    } else {
      ASSERT_EQ(mapping.GetOldestLsn(), lsn);
    }

    // xid < last_map_xid will not change mapping
    Xid decre_xid = next_xid - xid_step.Uniform(step);
    mapping.MapXidToLsn(decre_xid, lsn + 100);
    ASSERT_NO_FATAL_FAILURE(checkFn());

    // xid > last_map_xid but in same xid_pos of last_map_xid will not change
    // mapping
    Xid max_xid_in_same_xid_pos = mapping.MaxXidAtXidPosOfXid(next_xid);
    if (next_xid != max_xid_in_same_xid_pos) {
      Xid next_xid_in_same_xid_pos =
          next_xid + xid_step.Uniform(max_xid_in_same_xid_pos - next_xid) + 1;
      mapping.MapXidToLsn(next_xid_in_same_xid_pos, lsn + 100);
      mappings.emplace_back(std::make_pair(next_xid_in_same_xid_pos, lsn));
      ASSERT_NO_FATAL_FAILURE(checkFn());
      xid_start = next_xid_in_same_xid_pos;
    } else {
      xid_start = next_xid;
    }
  }
}

TEST(XidOldestLsnMappingTest, OldestXidBiggerThanLastSetXid) {
  XidOldestLsnMapping mapping(15, 6);
  Random64 xid_step(100);

  size_t xid_step_size = mapping.GetXidStepSize();
  Xid distance = mapping.GetXidMaxDistance() >> 4;
  Xid xid_start = 1;
  // make xid mapping ring buffer rewind
  Xid xid_end = mapping.GetXidMaxDistance() * 2;
  for (SequenceNumber lsn = kMinUnCommittedSeq; xid_start < xid_end; lsn++) {
    mapping.MapXidToLsn(xid_start, lsn);
    Xid oldest_xid = mapping.MaxXidAtXidPosOfXid(xid_start) +
                     xid_step.Uniform(xid_step_size) + 1;
    ASSERT_GT(oldest_xid, xid_start);
    mapping.SetOldestXid(oldest_xid);
    ASSERT_EQ(mapping.GetOldestXid(), oldest_xid);
    ASSERT_EQ(mapping.GetOldestLsn(), lsn);

    xid_start += xid_step.Uniform(distance);
  }
}

TEST(XidOldestLsnMappingTest, XidRewind) {
  XidOldestLsnMapping mapping(15, 6);

  Xid xid1 = 1000;
  SequenceNumber lsn1 = 100;
  mapping.MapXidToLsn(1000, lsn1);
  for (Xid tmp = 1; tmp <= xid1; tmp++) {
    ASSERT_EQ(mapping.GetOldestLsn(tmp), lsn1);
  }

  Xid xid_rewind = xid1 + mapping.GetXidMaxDistance();
  SequenceNumber lsn2 = 200;
  mapping.MapXidToLsn(xid_rewind, lsn2);
  Xid max_too_old_xid = mapping.MaxXidAtXidPosOfXid(xid1);
  for (Xid tmp = 1; tmp <= max_too_old_xid; tmp++) {
    ASSERT_EQ(mapping.GetOldestLsn(tmp), kMaxSequenceNumber);
  }
  for (Xid tmp = max_too_old_xid + 1; tmp <= xid_rewind; tmp++) {
    ASSERT_EQ(mapping.GetOldestLsn(tmp), lsn2);
  }

  mapping.SetOldestXid(xid1);
  ASSERT_EQ(mapping.GetOldestLsn(), kMaxSequenceNumber);
  mapping.SetOldestXid(max_too_old_xid + 1);
  ASSERT_EQ(mapping.GetOldestLsn(), 200);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
