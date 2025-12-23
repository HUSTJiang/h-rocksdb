#include <map>
#include <string>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

bool GetUnprepareSeqs(Slice* input,
                      std::map<SequenceNumber, size_t>* unprep_seqs);

void PutUnprepareSeqs(std::string* dst,
                      const std::map<SequenceNumber, size_t>& unprep_seqs);

std::string UnprepareSeqsToString(
    const std::map<SequenceNumber, size_t>& unprep_seqs);

Status ParseXid(const Slice &xid_str, Xid &xid);

std::string GetFileName(const std::string& fname);

}  // namespace ROCKSDB_NAMESPACE