#include "rocksdb/gaussdb/dump_write_batch.h"

#include <iostream>
#include <sstream>

#include "rocksdb/status.h"
#include "rocksdb/write_batch.h"

#include "db/write_batch_internal.h"
#include "utilities/transactions/gaussdb/gaussdb_utils.h"

namespace ROCKSDB_NAMESPACE {
namespace {

class DumpWriteBatchHandler : public WriteBatch::Handler {
 public:
  DumpWriteBatchHandler(std::stringstream& row, bool print_values,
                        bool is_write_committed, bool is_gaussdb)
      : row_(row),
        print_values_(print_values),
        is_write_committed_(is_write_committed),
        is_gaussdb_(is_gaussdb) {}

  ~DumpWriteBatchHandler() override = default;

  Status PutCF(uint32_t /*cf*/, const Slice& key,
               const Slice& value) override {
    AppendOp("Put", key, value);
    return Status::OK();
  }

  Status MergeCF(uint32_t /*cf*/, const Slice& key,
                 const Slice& value) override {
    AppendOp("Merge", key, value);
    return Status::OK();
  }

  Status DeleteCF(uint32_t /*cf*/, const Slice& key) override {
    AppendOp("Delete", key, Slice());
    return Status::OK();
  }

  Status SingleDeleteCF(uint32_t /*cf*/, const Slice& key) override {
    AppendOp("SingleDelete", key, Slice());
    return Status::OK();
  }

  Status DeleteRangeCF(uint32_t /*cf*/, const Slice& begin_key,
                       const Slice& end_key) override {
    row_ << "DeleteRange(" << begin_key.ToString(true) << ","
         << end_key.ToString(true) << ")";
    return Status::OK();
  }

  Status MarkBeginPrepare(bool unprepare) override {
    row_ << "BeginPrepare(" << (unprepare ? "1" : "0") << ")";
    return Status::OK();
  }

  Status MarkEndPrepare(const Slice& xid) override {
    row_ << "EndPrepare(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

  Status MarkNoop(bool empty_batch) override {
    row_ << "Noop(" << (empty_batch ? "1" : "0") << ")";
    return Status::OK();
  }

  Status MarkRollback(const Slice& xid) override {
    row_ << "Rollback(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

  Status MarkCommit(const Slice& xid) override {
    row_ << "Commit(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

  Status MarkCommitWithTimestamp(const Slice& xid,
                                 const Slice& commit_ts) override {
    row_ << "CommitWithTS(";
    OutputXid(xid);
    row_ << "," << commit_ts.ToString(true) << ")";
    return Status::OK();
  }

  Status MarkEndPrepareXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& /*unprep_seqs*/) override {
    row_ << "EndPrepareXIDAndLSN(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

  Status MarkCommitXIDAndCSNAndLSN(
      const Slice& xid, CommitSequenceNumber csn,
      const std::map<SequenceNumber, size_t>& /*unprep_seqs*/) override {
    row_ << "CommitXIDAndCSNAndLSN(";
    OutputXid(xid);
    row_ << "," << csn << ")";
    return Status::OK();
  }

  Status MarkRollbackXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& /*unprep_seqs*/) override {
    row_ << "RollbackXIDAndLSN(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

  Status MarkRollbackToSavePointXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& /*unprep_seqs*/) override {
    row_ << "RollbackToSavePointXIDAndLSN(";
    OutputXid(xid);
    row_ << ")";
    return Status::OK();
  }

 private:
  void AppendOp(const char* op, const Slice& key, const Slice& value) {
    row_ << op << "(" << key.ToString(true);
    if (print_values_) {
      row_ << ":" << value.ToString(true);
    }
    row_ << ")";
  }

  void OutputXid(const Slice& xid) {
    (void)is_write_committed_;
    (void)is_gaussdb_;
    row_ << xid.ToString(true);
  }

  std::stringstream& row_;
  bool print_values_;
  bool is_write_committed_;
  bool is_gaussdb_;
};

}  // namespace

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

  DumpWriteBatchHandler handler(row, print_values, is_write_committed,
                                is_gaussdb);
  status = batch.Iterate(&handler);
  if (!status.ok()) {
    row << "error: " << status.ToString();
  }

  return row.str();
}

}  // namespace ROCKSDB_NAMESPACE
