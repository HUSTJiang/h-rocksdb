#include "rocksdb/gaussdb/xlog.h"

#include <unordered_map>

namespace ROCKSDB_NAMESPACE {

std::shared_ptr<RecoveryStreamsMap> recovery_streams{nullptr};

static const std::unordered_map<LogDataType, std::string>
    log_data_type_string_map = {
        {kWal, "kWal"},
        {kManifest, "kManifest"},
        {kNewManifest, "kNewManifest"},
};

std::string LogDataTypeDebugString(LogDataType log_data_type) {
  static const std::string kInvalidLogDataType = "kInvalid";
  auto iter = log_data_type_string_map.find(log_data_type);
  if (iter == log_data_type_string_map.end()) {
    return kInvalidLogDataType;
  }

  return iter->second;
}

bool XlogDBIdIsValid(XlogDBId xlog_db_id) {
  return xlog_db_id != kInvalidXlogDBId;
}

}  // namespace ROCKSDB_NAMESPACE