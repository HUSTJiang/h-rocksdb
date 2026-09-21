#include "utilities/transactions/gaussdb/gaussdb_utils.h"

#include <sstream>
#include <vector>

#include "file/filename.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// format
// unprepare_seq :=
//    unprepare_batch_seq_start: varint64
//    unprepare_batch_cnt: varint64
// unprepare_seqs :=
//    count: varint32
//    data: unprepare_seq[count]
bool GetUnprepareSeqs(Slice* input,
                      std::map<SequenceNumber, size_t>* unprep_seqs) {
  uint32_t unprep_seqs_cnt = 0;
  if (!GetVarint32(input, &unprep_seqs_cnt)) {
    return false;
  }

  SequenceNumber batch_seq_start;
  uint64_t batch_cnt;
  for (uint32_t i = 0; i < unprep_seqs_cnt; i++) {
    if (!GetVarint64(input, &batch_seq_start) ||
        !GetVarint64(input, &batch_cnt)) {
      return false;
    }
    auto ret = unprep_seqs->emplace(batch_seq_start, batch_cnt);
    if (!ret.second) {
      return false;
    }
  }

  return true;
}

void PutUnprepareSeqs(std::string* dst,
                      const std::map<SequenceNumber, size_t>& unprep_seqs) {
  uint32_t unprep_seqs_cnt = static_cast<uint32_t>(unprep_seqs.size());
  std::vector<char> bufVec(kMaxVarint64Length * (unprep_seqs_cnt * 2 + 1));

  char *buf = &bufVec[0];
  char *ptr = EncodeVarint32(buf, unprep_seqs_cnt);
  for (const auto& iter : unprep_seqs) {
    ptr = EncodeVarint64(ptr, iter.first);
    ptr = EncodeVarint64(ptr, iter.second);
  }
  dst->append(buf, static_cast<size_t>(ptr - buf));
}

std::string UnprepareSeqsToString(
    const std::map<SequenceNumber, size_t>& unprep_seqs) {
  std::stringstream ss;
  ss << "UnprepareSeqs[" << std::to_string(unprep_seqs.size()) << "]:[";
  for (const auto& iter : unprep_seqs) {
    ss << "{" << iter.first << "-" << iter.second << "}";
  }
  ss << "]";
  return ss.str();
}

Status ParseXid(const Slice& xid_str, Xid& xid) {
  // Slice is not guaranteed to be null-terminated. When xid comes from a WriteBatch,
  // the bytes right after xid_str.data() + size() belong to the next field (e.g. unprepare_seqs),
  // not '\0'. Copy into a std::string which appends '\0' automatically.
  std::string tmp_xid_str(xid_str.data(), xid_str.size());
  errno = 0;
  Xid tmp_xid = std::strtoull(tmp_xid_str.c_str(), nullptr, 10);
  if (errno == ERANGE || tmp_xid == 0) {
    return Status::InvalidArgument(
        "Name of gaussdb txn must be string of uint64");
  }

  xid = tmp_xid;
  return Status::OK();
}

std::string GetFileName(const std::string& fname) {
  auto filename = fname.substr(fname.find_last_of(kFilePathSeparator) + 1);
  // workaround only for Windows that the file path could contain both
  // Windows FilePathSeparator and '/'
  filename = filename.substr(filename.find_last_of('/') + 1);
  return filename;
}

}  // namespace ROCKSDB_NAMESPACE
