#include "rocksdb/gaussdb/dump_write_batch.h"

#include <iostream>
#include <sstream>

#include "rocksdb/status.h"
#include "rocksdb/utilities/ldb_cmd.h"
#include "rocksdb/write_batch.h"

#include "db/write_batch_internal.h"
#include "utilities/transactions/gaussdb/gaussdb_utils.h"

namespace ROCKSDB_NAMESPACE {

std::string dump_write_batch(const char* record, unsigned int rec_size,
                             bool print_header, bool print_values,
                             bool is_write_committed, bool is_gaussdb) {
  Status status;
  WriteBatch batch;
  std::stringstream row;

  if (print_header) {
    row << "Sequence,Count,ByteSize,Key(s)";
    if (print_values) {
      row << ":value ";
    }
  }

  Slice slice_rec(record, rec_size);
  status = WriteBatchInternal::SetContents(&batch, slice_rec);

  row << WriteBatchInternal::Sequence(&batch) << ",";
  row << WriteBatchInternal::Count(&batch) << ",";
  row << WriteBatchInternal::ByteSize(&batch) << ",";

  InMemoryHandler handler(row, print_values, is_write_committed, is_gaussdb);
  status = batch.Iterate(&handler);
  if (!status.ok()) {
    row << "error: " << status.ToString();
  }

  return row.str();
}

}  // namespace ROCKSDB_NAMESPACE
