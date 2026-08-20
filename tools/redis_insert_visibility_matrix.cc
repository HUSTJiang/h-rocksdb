#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <unistd.h>

#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

using namespace rocksdb;

namespace {

template <typename T, typename = void>
struct HasHashFanout : std::false_type {};

template <typename T>
struct HasHashFanout<T, std::void_t<decltype(std::declval<T&>().hash_fanout)>>
    : std::true_type {};

template <typename T>
uint32_t SetHashFanout(T* options, uint32_t fanout) {
  if constexpr (HasHashFanout<T>::value) {
    options->hash_fanout = fanout;
    return fanout;
  }
  return 0;
}

void AppendBigEndian32(std::string* out, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xffU));
  }
}

void AppendBigEndian64(std::string* out, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xffULL));
  }
}

std::string DeltaKey(uint32_t dbid, uint32_t relid, uint64_t cuid,
                     uint32_t offset, uint64_t udseq) {
  std::string key;
  key.reserve(28);
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, relid);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, offset);
  AppendBigEndian64(&key, udseq);
  return key;
}

std::string DeltaPrefix(uint32_t dbid, uint32_t relid, uint64_t cuid) {
  return DeltaKey(dbid, relid, cuid, 0, 0).substr(0, 16);
}

struct Version {
  std::string key;
  std::string value;
  uint64_t xmin;
  SequenceType xmin_type;
  uint64_t xmax;
  SequenceType xmax_type;
};

Status CollectVersions(TransactionDB* db, ColumnFamilyHandle* cf,
                       const std::string& prefix,
                       std::vector<Version>* result) {
  result->clear();
  Slice lower(prefix);
  ReadOptions options;
  options.total_order_seek = true;
  options.iterate_lower_bound = &lower;
  options.xmin = 1;
  std::unique_ptr<AllVersionsIterator> iterator(
      db->GetAllVersionsForDelta(options, cf));
  if (!iterator) {
    return Status::Corruption("GetAllVersionsForDelta returned null");
  }
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    const VersionEntry entry = iterator->Entry();
    result->push_back({entry.key.ToString(), entry.value.ToString(), entry.xmin,
                       entry.xmin_type, entry.xmax, entry.xmax_type});
  }
  return iterator->status();
}

enum class IndexCleanup { kDelete, kSingleDelete, kDeleteRange };
enum class DeltaCleanup { kDelete, kSingleDelete };
enum class WritePath { kOptimized, kTxnBuffered, kTxnFlushed };

const char* Name(IndexCleanup value) {
  switch (value) {
    case IndexCleanup::kDelete:
      return "index-delete";
    case IndexCleanup::kSingleDelete:
      return "index-single-delete";
    case IndexCleanup::kDeleteRange:
      return "index-delete-range";
  }
  return "unknown";
}

const char* Name(DeltaCleanup value) {
  return value == DeltaCleanup::kDelete ? "delta-delete"
                                         : "delta-single-delete";
}

const char* Name(WritePath value) {
  switch (value) {
    case WritePath::kOptimized:
      return "optimized";
    case WritePath::kTxnBuffered:
      return "txn-buffered";
    case WritePath::kTxnFlushed:
      return "txn-flushed";
  }
  return "unknown";
}

struct Case {
  IndexCleanup index_cleanup;
  DeltaCleanup delta_cleanup;
  WritePath path;
  bool delta_first;
  int extra_index_keys;
};

Status PutIndexCleanup(WriteBatch* batch, IndexCleanup cleanup,
                       ColumnFamilyHandle* index_cf, const std::string& key,
                       const std::string& range_end) {
  switch (cleanup) {
    case IndexCleanup::kDelete:
      return batch->Delete(index_cf, key);
    case IndexCleanup::kSingleDelete:
      return batch->SingleDelete(index_cf, key);
    case IndexCleanup::kDeleteRange:
      return batch->DeleteRange(index_cf, key, range_end);
  }
  return Status::InvalidArgument("unknown index cleanup");
}

Status PutDeltaCleanup(WriteBatch* batch, DeltaCleanup cleanup,
                       ColumnFamilyHandle* delta_cf, const std::string& key) {
  return cleanup == DeltaCleanup::kDelete ? batch->Delete(delta_cf, key)
                                           : batch->SingleDelete(delta_cf, key);
}

Status CheckUnpreparedDelete(TransactionDB* db, ColumnFamilyHandle* delta_cf,
                             const std::string& prefix,
                             const std::string& delta_key, uint32_t xid,
                             bool* exposed_insert) {
  std::vector<Version> versions;
  Status status = CollectVersions(db, delta_cf, prefix, &versions);
  if (!status.ok()) {
    return status;
  }
  size_t found = 0;
  *exposed_insert = false;
  for (const auto& version : versions) {
    if (version.key == delta_key && version.value == "I") {
      ++found;
      if (version.xmax != xid || version.xmax_type != SequenceType::XID) {
        *exposed_insert = true;
      }
    }
  }
  return found == 1 ? Status::OK()
                    : Status::Corruption("expected exactly one unprepared I");
}

Status ApplyCleanup(TransactionDB* db, ColumnFamilyHandle* index_cf,
                    ColumnFamilyHandle* delta_cf,
                    ColumnFamilyHandle* cudesc_cf, const Case& test_case,
                    uint32_t xid, CommitSequenceNumber csn,
                    const std::string& index_key, const std::string& range_end,
                    const std::string& delta_key,
                    const std::string& delta_prefix,
                    bool* unprepared_exposed) {
  *unprepared_exposed = false;
  auto append = [&](WriteBatch* batch) {
    Status status;
    if (test_case.delta_first) {
      status = PutDeltaCleanup(batch, test_case.delta_cleanup, delta_cf,
                               delta_key);
      if (status.ok()) {
        status = PutIndexCleanup(batch, test_case.index_cleanup, index_cf,
                                 index_key, range_end);
      }
    } else {
      status = PutIndexCleanup(batch, test_case.index_cleanup, index_cf,
                               index_key, range_end);
      if (status.ok()) {
        status = PutDeltaCleanup(batch, test_case.delta_cleanup, delta_cf,
                                 delta_key);
      }
    }
    if (status.ok()) {
      status = batch->Put(cudesc_cf, delta_key, "cudesc-clean");
    }
    return status;
  };

  if (test_case.path == WritePath::kOptimized) {
    WriteBatch batch;
    Status status = append(&batch);
    if (!status.ok()) {
      return status;
    }
    TransactionDBWriteOptimizations optimizations;
    optimizations.skip_concurrency_control = true;
    optimizations.skip_duplicate_key_check = true;
    return db->Write(WriteOptions(), optimizations, &batch);
  }

  std::unique_ptr<Transaction> txn(db->BeginTransaction(WriteOptions()));
  if (!txn) {
    return Status::Corruption("BeginTransaction returned null");
  }
  Status status = txn->SetName(std::to_string(xid));
  if (status.ok()) {
    // Redis submits a mixed WriteBatch. Transactional DeleteRange is not a
    // public operation, so append it to the transaction-owned physical batch.
    status = append(txn->GetWriteBatch()->GetWriteBatch());
  }
  if (status.ok() && test_case.path == WritePath::kTxnFlushed) {
    status = txn->FlushWriteBufferToDB();
  }
  if (status.ok() && test_case.path == WritePath::kTxnFlushed) {
    status = CheckUnpreparedDelete(db, delta_cf, delta_prefix, delta_key, xid,
                                   unprepared_exposed);
  }
  if (status.ok()) {
    status = static_cast<GaussdbTxn*>(txn.get())->CommitWithCsn(csn);
  }
  return status;
}

Status RunCase(const Case& test_case, uint32_t requested_fanout,
               bool* exposed_insert, std::string* diagnostic) {
  const std::string path = "/tmp/redis-insert-visibility-matrix-" +
                           std::to_string(static_cast<long long>(getpid())) +
                           "-" + std::to_string(reinterpret_cast<uintptr_t>(
                                      diagnostic));
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.avoid_flush_during_shutdown = true;
  const uint32_t effective_fanout = SetHashFanout(&options, requested_fanout);
  DestroyDB(path, options).PermitUncheckedError();

  DB* bootstrap_raw = nullptr;
  Status status = DB::Open(options, path, &bootstrap_raw);
  if (!status.ok()) {
    return status;
  }
  std::unique_ptr<DB> bootstrap(bootstrap_raw);
  for (const char* name : {"index", "delta", "cudesc"}) {
    ColumnFamilyHandle* handle = nullptr;
    status = bootstrap->CreateColumnFamily(ColumnFamilyOptions(options), name,
                                            &handle);
    if (!status.ok()) {
      return status;
    }
    delete handle;
  }
  bootstrap.reset();

  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* raw = nullptr;
  status = TransactionDB::Open(DBOptions(options), txn_options, path,
                               descriptors, &handles, &raw);
  if (!status.ok()) {
    return status;
  }
  std::unique_ptr<TransactionDB> db(raw);
  auto close = [&] {
    for (auto* handle : handles) {
      delete handle;
    }
    handles.clear();
    db.reset();
  };

  ColumnFamilyHandle* index_cf = handles[1];
  ColumnFamilyHandle* delta_cf = handles[2];
  ColumnFamilyHandle* cudesc_cf = handles[3];
  const uint32_t dbid = 0x80000006;
  const uint32_t relid = 0x8000005c;
  const uint64_t cuid = 1029;
  const std::string delta_key = DeltaKey(dbid, relid, cuid, 0, 1);
  const std::string delta_prefix = DeltaPrefix(dbid, relid, cuid);
  const std::string index_key = "redis/index/" + std::to_string(cuid);
  const std::string range_end = "redis/index/" + std::to_string(cuid + 1);
  bool unprepared_exposed = false;

  std::unique_ptr<Transaction> insert(db->BeginTransaction(WriteOptions()));
  if (!insert) {
    close();
    return Status::Corruption("BeginTransaction returned null");
  }
  status = insert->SetName("100");
  if (status.ok()) status = insert->Put(delta_cf, delta_key, "I");
  if (status.ok()) status = insert->Put(index_cf, index_key, "index-I");
  if (status.ok()) status = insert->Put(cudesc_cf, delta_key, "cudesc-I");
  for (int index = 0; status.ok() && index < test_case.extra_index_keys;
       ++index) {
    status = insert->Put(index_cf,
                         "redis/index/" + std::to_string(cuid) + "." +
                             std::to_string(index),
                         "index-extra");
  }
  if (status.ok()) {
    status = static_cast<GaussdbTxn*>(insert.get())
                 ->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL);
  }
  insert.reset();
  if (status.ok()) {
    for (auto* handle : handles) {
      status = db->Flush(FlushOptions(), handle);
      if (!status.ok()) break;
    }
  }
  if (status.ok()) {
    status = ApplyCleanup(db.get(), index_cf, delta_cf, cudesc_cf, test_case,
                          /*xid=*/101,
                          COMMITSEQNO_FIRST_NORMAL + 1, index_key, range_end,
                          delta_key, delta_prefix, &unprepared_exposed);
    if (unprepared_exposed) {
      *exposed_insert = true;
      *diagnostic = "unprepared fanout=" +
                    std::to_string(effective_fanout) + " " +
                    Name(test_case.path) + " " +
                    Name(test_case.index_cleanup) + " " +
                    Name(test_case.delta_cleanup) +
                    (test_case.delta_first ? " delta-first" : " index-first") +
                    " extra-index=" +
                    std::to_string(test_case.extra_index_keys) +
                    " expected xmax=XID(101)";
    }
  }
  if (status.ok()) {
    for (auto* handle : handles) {
      status = db->Flush(FlushOptions(), handle);
      if (!status.ok()) break;
    }
  }
  if (status.ok()) {
    status = db->CompactRange(CompactRangeOptions(), delta_cf, nullptr,
                              nullptr);
  }
  if (status.ok()) {
    close();
    raw = nullptr;
    status = TransactionDB::Open(DBOptions(options), txn_options, path,
                                 descriptors, &handles, &raw);
    db.reset(raw);
  }
  if (status.ok()) {
    std::vector<Version> versions;
    status = CollectVersions(db.get(), handles[2], delta_prefix, &versions);
    if (status.ok()) {
      *exposed_insert = unprepared_exposed;
      size_t found = 0;
      for (const auto& version : versions) {
        if (version.key == delta_key && version.value == "I") {
          ++found;
          if (version.xmax == COMMITSEQNO_INVALID ||
              version.xmax_type == SequenceType::UNKNOWN) {
            *exposed_insert = true;
            *diagnostic = "fanout=" + std::to_string(effective_fanout) +
                          " " + Name(test_case.path) + " " +
                          Name(test_case.index_cleanup) + " " +
                          Name(test_case.delta_cleanup) +
                          (test_case.delta_first ? " delta-first" :
                                                   " index-first") +
                          " extra-index=" +
                          std::to_string(test_case.extra_index_keys) +
                          " xmin=" + std::to_string(version.xmin) +
                          " xmax=" + std::to_string(version.xmax);
          }
        }
      }
      if (found != 1) {
        status = Status::Corruption("expected exactly one old InsertType");
      }
    }
  }
  close();
  DestroyDB(path, options).PermitUncheckedError();
  return status;
}

}  // namespace

int main(int argc, char** argv) {
  const uint32_t fanout = argc == 2
                              ? static_cast<uint32_t>(std::strtoul(argv[1], nullptr, 10))
                              : 0;
  size_t executed = 0;
  for (IndexCleanup index_cleanup : {IndexCleanup::kDelete,
                                     IndexCleanup::kSingleDelete,
                                     IndexCleanup::kDeleteRange}) {
    for (DeltaCleanup delta_cleanup : {DeltaCleanup::kDelete,
                                       DeltaCleanup::kSingleDelete}) {
      for (WritePath path : {WritePath::kOptimized, WritePath::kTxnBuffered,
                             WritePath::kTxnFlushed}) {
        for (bool delta_first : {false, true}) {
          for (int extra_index_keys : {0, 1, 8}) {
            const Case test_case{index_cleanup, delta_cleanup, path,
                                 delta_first, extra_index_keys};
            bool exposed_insert = false;
            std::string diagnostic;
            const Status status =
                RunCase(test_case, fanout, &exposed_insert, &diagnostic);
            ++executed;
            if (!status.ok()) {
              std::cerr << "CASE ERROR " << Name(path) << " "
                        << Name(index_cleanup) << " " << Name(delta_cleanup)
                        << ": " << status.ToString() << '\n';
              return 2;
            }
            if (exposed_insert) {
              std::cerr << "EXPOSED_INSERT " << diagnostic << '\n';
              return 1;
            }
          }
        }
      }
    }
  }
  std::cout << "PASS " << executed
            << " redis-insert mixed-batch visibility cases\n";
  return 0;
}
