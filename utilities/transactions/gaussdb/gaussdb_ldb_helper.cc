#include "utilities/transactions/gaussdb/gaussdb_ldb_helper.h"

#include <mutex>

#include "rocksdb/comparator.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/utilities/object_registry.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// used to bypass ldb operations that ONLY modifies MANIFEST metadata
// (file number, level), e.g. ldb unsafe_remove_sst
class DummyKVPackComparator : public Comparator {
 public:
  const char* Name() const override { return "KVPack Comparator"; }
  int Compare(const Slice& /*a*/, const Slice& /*b*/) const override {
    return 0;
  }
  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}
  void FindShortSuccessor(std::string* /*key*/) const override {}
};

const Comparator* GetDummyComparator() {
  static const DummyKVPackComparator instance;
  return &instance;
}

IOStatus DummyWriteToXlogFunc(XlogDBId /*xlog_db_id*/,
                              uint16_t /*xlog_bucket_id*/,
                              LogDataType /*log_data_type*/,
                              const char* /*log_data*/,
                              size_t /*log_data_len*/,
                              uint64_t* /*start_lsn*/, bool /*flush*/) {
  return IOStatus::OK();
}

}  // namespace

void RegisterKVPackComparator() {
  static std::once_flag once;
  std::call_once(once, []() {
    ObjectLibrary::Default()->AddFactory<const Comparator>(
        GetDummyComparator()->Name(),
        [](const std::string& /*uri*/,
           std::unique_ptr<const Comparator>* /*guard*/,
           std::string* /*errmsg*/) { return GetDummyComparator(); });
  });
}

void PrepareLDBOptionsForGaussdb(DBOptions& options) {
  options.write_manifest_to_xlog = true;
  options.write_wal_to_xlog = false;
  options.write_to_xlog_func = DummyWriteToXlogFunc;
}

}  // namespace ROCKSDB_NAMESPACE
