#pragma once

#include <map>

#include "rocksdb/io_status.h"
#include "rocksdb/slice.h"

#include "rocksdb/stream_queue.h"

namespace ROCKSDB_NAMESPACE {

using XlogDBId = uint64_t;

using RecoveryStreamsMap = std::map<XlogDBId, std::shared_ptr<Stream>>;

extern std::shared_ptr<RecoveryStreamsMap> recovery_streams;

using XlogLsn = uint64_t;

constexpr XlogLsn kInvalidXlogLsn = 0;

constexpr XlogDBId kInvalidXlogDBId = 0;

constexpr uint16_t kInvalidBucketId = -1;

// rocksdb write meta/data log to xlog
// log data format:
//    log_data xlog_data_type
// log_data:
//    write_batch, see write_batch.cc
//    manifest log, see version_edit.cc
//    new manifest log: new_manifest_log_file_number(uint64_t),
//                      new_manifest_log_file_content
//
// XLOG allows to store some information in high 4 bits of log
// record xl_info field. Use it to store LogDataType.
enum LogDataType : unsigned char {
  kWal = 0x10,       // wal data
  kManifest = 0x20,  // manifest log data
  kNewManifest =
      0x30,  // new manifest file name when create or switch manifest file
};

std::string LogDataTypeDebugString(LogDataType log_data_type);

bool XlogDBIdIsValid(XlogDBId xlog_db_id);

}  // namespace ROCKSDB_NAMESPACE