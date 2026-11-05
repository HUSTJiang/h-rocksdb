#pragma once

#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/utilities/transaction_db.h"

namespace ROCKSDB_NAMESPACE {

class XlogApplyer {
 public:
  // Open the xlog applyer with the specified "name" for apply xlog
  // Stores a pointer to a heap-allocated database in *ptr and returns
  // OK on success.
  // Stores nullptr in *ptr and returns a non-OK status on error.
  //
  // Caller must delete *ptr when it is no longer needed.
  static Status Open(const DBOptions& db_options, const std::string& dbname,
                     XlogApplyer** ptr);

  // Overload that accepts TransactionDBOptions so that get_dws_csn_callback
  // can be propagated to TwoPhaseTxnManager for csnlog correction during
  // recovery.
  static Status Open(const DBOptions& db_options,
                     const TransactionDBOptions& txn_db_options,
                     const std::string& dbname, XlogApplyer** ptr);

  XlogApplyer() {}

  XlogApplyer(const XlogApplyer&) = delete;
  void operator=(const XlogApplyer&) = delete;

  virtual ~XlogApplyer() {}

  virtual Status Close() = 0;

  virtual Status ApplyXlog(XlogDBId xlog_db_id, LogDataType log_data_type,
                           const char* log_data, size_t log_data_len,
                           uint64_t log_number) = 0;

  virtual Status Checkpoint(uint64_t* redo_log_number) = 0;

  static std::string XlogToString(XlogDBId xlog_db_id, uint16_t xlog_bucket_id,
                                  LogDataType log_data_type,
                                  const char* log_data, size_t log_data_len,
                                  uint64_t log_number);
  virtual std::unordered_map<uint32_t, uint64_t> GetColumnFamilyMaxLogNumber() const = 0;
};

}  // namespace ROCKSDB_NAMESPACE