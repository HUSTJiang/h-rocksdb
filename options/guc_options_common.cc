#include "rocksdb/gaussdb/guc_options_common.h"

#include "db/db_impl/db_impl.h"

namespace ROCKSDB_NAMESPACE {

Status CheckOptionsValid(
    const DBOptions& dbOptions, const ColumnFamilyOptions& cfOptions) {
  ColumnFamilyDescriptor cfd;
  cfd.options = cfOptions;

  std::vector<ColumnFamilyDescriptor> cfdList = {cfd};
  return DBImpl::ValidateOptions(dbOptions, cfdList);
}

} // namespace ROCKSDB_NAMESPACE